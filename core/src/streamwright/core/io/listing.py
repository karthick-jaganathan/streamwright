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
File listings with their metadata (the `files` lookup: streamwright.core.jobs.lookups.listing), through the same locked
reader that reads the files: a path (a file or a glob, checked against the roots as a read's) lists its files with
their size and times. Object stores list with DuckDB's read_blob without the content (the listing's own size and
Last-Modified); local files add os.stat's change and birth times. A name a read would refuse (a glob character, `?`,
`%`, `#`, a backslash) or that would break SQL text (`'`) is left out and counted, never failed on. The folders right
under a prefix (a read path's {folder}: streamwright.core.jobs.path_windows) are listed here too, for every reader.
"""

from __future__ import annotations

import datetime
import os
import re
from dataclasses import dataclass
from typing import Any

import duckdb

from streamwright.core.io.file_formats import ReadError
from streamwright.core.io.local import LocalLocation
from streamwright.core.io.locations import FileLocation, url_problem
from streamwright.core.io.sandbox import DuckDBSandbox, message

__all__ = ["UNREADABLE_NAME", "ListedFile", "folder_names", "list_local", "list_store", "resolve_prefix"]

UNREADABLE_NAME = re.compile(r"[*\[\]?%#\\']")



def resolve_prefix(resolve, prefix):
    """`prefix` (a folder; empty: the first root) resolved by `resolve`, which takes the paths of files: a file name is
    put after it to resolve, then taken off."""
    return resolve(prefix + "_")[:-1]


def folder_names(base, list_keys=None):
    """
    The names of the folders right under `base`: a local folder (one directory read), or a URL prefix ending in `/`
    whose keys `list_keys(pattern)` lists (object stores have no folders of their own: every key below is listed).
    """
    if "://" not in base:
        try:
            return sorted(entry.name for entry in os.scandir(base) if entry.is_dir())
        except (FileNotFoundError, NotADirectoryError):
            return []
    return sorted({url[len(base):].split("/", 1)[0] for url in list_keys(base + "*/**") if url.startswith(base)})


@dataclass(frozen=True)
class ListedFile:
    """A listed file: its location (what a read step's path accepts: an absolute path or a URL), root and metadata."""
    path: str
    root: str
    size: int | None
    modified: datetime.datetime | None
    changed: datetime.datetime | None = None          # local files: the inode's last change (not a creation time)
    created: datetime.datetime | None = None          # local files where the system keeps a birth time


def _utc(seconds: Any) -> datetime.datetime | None:
    return None if seconds is None else datetime.datetime.fromtimestamp(seconds, datetime.UTC)


def list_local(location: LocalLocation, path: str) -> tuple[list[ListedFile], int]:
    """(the files `path` names under the roots, in name order; how many were left out). AccessError, ReadError."""
    files, skipped, seen = [], 0, set()
    for found in location.matches(path)[1]:
        real = os.path.realpath(found)
        if not os.path.isfile(real) or real in seen:              # a folder, a broken link, or listed already
            continue
        root = location.root_of(real)
        if root is None or UNREADABLE_NAME.search(real):          # a link out of the roots, or an unreadable name
            skipped += 1
            continue
        try:
            stat = os.stat(real)
        except OSError as exc:
            raise ReadError("cannot list %s: %s" % (found, exc.strerror or exc)) from None
        seen.add(real)
        files.append(ListedFile(real, root, stat.st_size, _utc(stat.st_mtime), _utc(stat.st_ctime),
                                _utc(getattr(stat, "st_birthtime", None))))
    return files, skipped


def list_store(sandbox: DuckDBSandbox, location: FileLocation, path: str) -> tuple[list[ListedFile], int]:
    """
    (the objects `path` names under the roots, in name order; how many were left out): one listing with the objects'
    size and Last-Modified, their content never read. AccessError (a path outside the roots), ReadError.
    """
    url = location.resolve_path(path)
    try:
        rows = sandbox.connection.execute("SELECT filename, size, last_modified FROM read_blob(?)", [url]).fetchall()
    except duckdb.Error as exc:
        text = sandbox.mask(message(exc))
        if location.store.not_found.search(text):
            return [], 0
        raise ReadError("cannot list %s: %s" % (url, text)) from None
    files, skipped = [], 0
    for found, size, modified in sorted(rows, key=lambda row: row[0]):
        if found.endswith("/"):                                    # a folder marker
            continue
        root = location.root_of(found)
        if root is None or url_problem(location.store, found) or UNREADABLE_NAME.search(found.split("://", 1)[-1]):
            skipped += 1
            continue
        when = modified.astimezone(datetime.UTC) if isinstance(modified, datetime.datetime) else None
        files.append(ListedFile(found, root, size, when))
    return files, skipped
