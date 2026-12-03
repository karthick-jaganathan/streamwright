# /*************************************************************************
# * Copyright 2026 Karthick Jaganathan
# *
# * Licensed under the Apache License, Version 2.0 (the "License");
# * you may not use this file except in compliance with the License.
# * You may obtain a copy of the License at
# *
# * https://www.apache.org/licenses/LICENSE-2.0
# *
# * Unless required by applicable law or agreed to in writing, software
# * distributed under the License is distributed on an "AS IS" BASIS,
# * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# * See the License for the specific language governing permissions and
# * limitations under the License.
# **************************************************************************/

"""
The `files` lookup: the files under `path` of a file connection of the job (files, s3, gcs, azure_blob), one row each,
listed through the connector's own locked reader with the connection's roots and credentials (streamwright.core.io.
listing). `path` takes a read's date windows (`days`, `hours`, `folders`, `timezone`: dated at the run's start in the
job's time zone), so only the window's folders are listed; `for_each` lists once per row of another lookup (`{{ row.*
}}` in `path`), at most fan_out.concurrency at once.

Columns: path (the location a read step's path takes), name, folder, path_id (a short hash of path, for scopes), size,
modified (UTC), changed and created (local files where the system has them, else null); `day` / `hour` (the window's
own) when the path has {day} / {hour}; path_pattern's named groups (null when it does not match); with for_each, the
row's columns (a file's own win). `modified_after` keeps the files modified after a time or within a duration;
`max_files` per listing (10000) fails the lookup rather than cut it; `sql` shapes the listing (the table `files`), its
`:name` parameters bound from `params`. One INFO line tells each path listed and its files, and the sql's rows.
"""

import datetime
import hashlib
import logging
import re
import threading
from concurrent.futures import ThreadPoolExecutor

from streamwright.core.config.inputs import InputError, parse_duration
from streamwright.core.jobs.grammar import CONNECTION_HTTP_KEYS, CONNECTION_POLICY_KEYS
from streamwright.core.jobs.lookups.extract import LookupFailedError
from streamwright.core.jobs.lookups.tables import Rows, query_tables, table_rows
from streamwright.core.jobs.path_windows import WINDOW_ARGUMENTS, read_paths
from streamwright.core.runtime.connector_types import ConnectorContext, ConnectorError
from streamwright.core.runtime.logs import fields
from streamwright.core.runtime.logs.context import bind

__all__ = ["DEFAULT_MAX_FILES", "FILE_COLUMNS", "files_lookup", "modified_after"]

LOG = logging.getLogger("streamwright.lookups")
DEFAULT_MAX_FILES = 10000
_SHOWN_LISTINGS = 6                              # the listings the log line names; the rest are counted
FILE_COLUMNS = (("path", "VARCHAR"), ("name", "VARCHAR"), ("folder", "VARCHAR"), ("path_id", "VARCHAR"),
                ("size", "BIGINT"), ("modified", "TIMESTAMPTZ"), ("changed", "TIMESTAMPTZ"),
                ("created", "TIMESTAMPTZ"))
_NOT_AUTH = frozenset(("provider", "policy", "http", *CONNECTION_HTTP_KEYS, *CONNECTION_POLICY_KEYS))


def modified_after(value, now=None):
    """The time a `modified_after` (a duration such as 30d, or an ISO date or time; UTC unless it says) stands for."""
    if value is None:
        return None
    try:
        return (now or datetime.datetime.now(datetime.UTC)) - parse_duration(str(value))
    except InputError:
        pass
    try:
        found = datetime.datetime.fromisoformat(str(value))
    except ValueError:
        raise ValueError("modified_after: %r is neither a duration (30d, 12h) nor an ISO date or time" % (
            value,)) from None
    return found if found.tzinfo is not None else found.replace(tzinfo=datetime.UTC)


class _JobMasking:
    """The job's masking as a connector's redactor: what the connector obtains (a token) is masked in the job's logs."""

    def __init__(self, context):
        self._enrol, self._redact = context.enrol, context.redact

    def add(self, value):
        self._enrol(value)

    def __call__(self, text):
        return self._redact(text)


def _reader(name, provider, connection, context):
    """(session, reader) of the connection through its connector's source adapter, which must hold files."""
    from streamwright.core.runtime import components, source_connectors  # noqa: PLC0415  import cycle via io.file_rules
    try:
        definition = components.load(provider)
    except components.ComponentLoadError as exc:
        raise LookupFailedError("lookup %r: connector %r: %s" % (name, provider, exc)) from None
    auth = {key: value for key, value in connection.items() if key not in _NOT_AUTH}
    try:
        session = source_connectors.open_session(definition, auth, ConnectorContext(provider, _JobMasking(context)))
    except ConnectorError as exc:
        raise LookupFailedError("lookup %r: cannot open the connection: %s" % (name, exc)) from None
    reader = getattr(session, "reader", None)
    if not callable(getattr(reader, "listing", None)):
        _close(session)
        raise LookupFailedError("lookup %r: a %s connection holds no files its connector can list" % (name, provider))
    return session, reader


def _close(session):
    if callable(getattr(session, "close", None)):
        session.close()


class _Listing:
    """One lookup's listing: its spec rendered per row, its windows, filters and columns."""

    def __init__(self, name, spec, context):
        self.name, self.spec, self.context = name, spec, context
        self.now = datetime.datetime.now(datetime.UTC)
        self.pattern = re.compile(spec["path_pattern"]) if spec.get("path_pattern") else None
        self.after = modified_after(spec.get("modified_after"), self.now)
        self.cap = int(spec.get("max_files") or DEFAULT_MAX_FILES)
        self.windows = [kind for kind in ("day", "hour") if spec.get(kind + "s") is not None]
        self.skipped, self.older, self._lock = 0, 0, threading.Lock()

    def columns(self, rows_columns):
        own = [*FILE_COLUMNS, *((kind, "DATE" if kind == "day" else "TIMESTAMP") for kind in self.windows),
               *((group, "VARCHAR") for group in (self.pattern.groupindex if self.pattern else ()))]
        names = {column for column, _ in own}
        return own + [(column, kind) for column, kind in rows_columns if column not in names]

    def files(self, reader, row):
        """(the rows of one listing (of `row`, with for_each), [(each path it listed, the files kept of it)])."""
        context = self.context if row is None else self.context.with_row(row)
        arguments = {key: self.spec[key] for key in WINDOW_ARGUMENTS if self.spec.get(key) is not None}
        arguments["path"] = context.render(self.spec["path"])
        found, counts = [], []
        for window in read_paths(arguments, batch_ts=self.now, timezone=self.context.timezone,
                                 list_folders=reader.folders):
            files, skipped = reader.listing(window.path)
            kept = [listed for listed in files
                    if self.after is None or listed.modified is None or listed.modified > self.after]
            with self._lock:
                self.skipped, self.older = self.skipped + skipped, self.older + len(files) - len(kept)
            found.extend(self._row(listed, window.window, row) for listed in kept)
            counts.append((window.path, len(kept)))
            if len(found) > self.cap:
                raise LookupFailedError("lookup %r: %s lists more than %d files (max_files): narrow it with a date "
                                        "window or modified_after, or raise max_files" % (
                                            self.name, arguments["path"], self.cap))
        return found, counts

    def _row(self, listed, window, row):
        name = listed.path.rsplit("/", 1)[-1]
        found = {"path": listed.path, "name": name, "folder": listed.path[:-len(name) - 1],
                 "path_id": hashlib.sha256(listed.path.encode("utf-8")).hexdigest()[:16], "size": listed.size,
                 "modified": listed.modified, "changed": listed.changed, "created": listed.created}
        for kind in self.windows:
            found[kind] = (datetime.date.fromisoformat(window) if kind == "day" else
                           datetime.datetime.strptime(window, "%Y-%m-%dT%H")) if window else None
        if self.pattern is not None:
            match = self.pattern.search(listed.path)
            found.update(match.groupdict() if match else dict.fromkeys(self.pattern.groupindex))
        return {**found, **{key: value for key, value in (row or {}).items() if key not in found}}


def files_lookup(name, spec, context):
    """A `files` lookup's rows (Rows; typed columns, kept when no file is listed)."""
    raw = (context.job.get("connections") or {}).get(spec.get("connection"))
    if not isinstance(raw, dict):
        raise LookupFailedError("lookup %r: no connection %r in the job" % (name, spec.get("connection")))
    connection = context.render(raw)
    sources = table_rows(spec["for_each"], context.lookup(spec["for_each"])) if spec.get("for_each") else None
    try:
        listing = _Listing(name, spec, context)
    except (ValueError, re.error) as exc:
        raise LookupFailedError("lookup %r: %s" % (name, exc)) from None
    rows = list(sources) if sources is not None else [None]
    workers = max(1, min(len(rows), context.concurrency))
    shares = [rows[index::workers] for index in range(workers)]

    def work(share):
        session, reader = _reader(name, connection.get("provider"), connection, context)
        try:
            return [listing.files(reader, row) for row in share]
        except (OSError, ValueError) as exc:                 # AccessError, ReadError, a bad window
            raise LookupFailedError("lookup %r: %s" % (name, exc)) from None
        finally:
            _close(session)

    if workers == 1:
        listed = work(rows)
    else:
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="streamwright-lookup") as pool:
            parts = [future.result() for future in [pool.submit(bind(work), share) for share in shares]]
        listed = [parts[index % workers][index // workers] for index in range(len(rows))]
    if listing.skipped:
        LOG.warning("lookup %s: %d file name(s) left out: a read cannot take them (a glob character, ?, %%, #, a "
                    "backslash or ')", name, listing.skipped)
    found = Rows([file for files, _ in listed for file in files], listing.columns(sources.columns if sources else ()))
    rows = query_tables(name, {"files": found}, spec["sql"], context.render(spec.get("params")) or {}) \
        if spec.get("sql") else None
    LOG.info("%s", _summary(name, [count for _, counts in listed for count in counts], len(found), listing.older,
                            None if rows is None else len(rows)),
             extra=fields(event="lookup_listed", records=len(found if rows is None else rows)))
    return found if rows is None else rows


def _summary(name, counts, files, older, rows):
    """`lookup NAME: N file(s): PATH n, ...` (its first listings), what modified_after left out, and its sql's rows."""
    shown = ", ".join("%s %d" % (path, number) for path, number in counts[:_SHOWN_LISTINGS]) or "nothing listed"
    if len(counts) > _SHOWN_LISTINGS:
        shown += ", and %d more listing(s)" % (len(counts) - _SHOWN_LISTINGS)
    text = "lookup %s: %d file(s): %s" % (name, files, shown)
    if older:
        text += " (%d older than modified_after left out)" % older
    return text if rows is None else text + "; %d row(s) after its sql" % rows
