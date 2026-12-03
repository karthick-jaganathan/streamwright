#!/usr/bin/env python
# /*************************************************************************
# * Copyright 2025 Karthick Jaganathan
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
A run's own log file (--log-dir, STREAMWRIGHT_LOG_DIR), besides stderr: DIR/YYYY/MM/DD/<job>.<run_id>.<time>.log, the
run's lines (those of its request id) as JSON lines, as --log-format json writes them, whatever stderr's format. The
day and <time> (20261201T093015Z) are the run's start, in UTC.

- The cap (--log-max-size; 0: none): past it, the file keeps its first tenth (<name>.log) and its last nine tenths in
  segments (<name>.log.1, .2, ...; the oldest goes first), and a line says what was dropped between them.
- When the run ends, the file becomes <name>.log.gz: gzip blocks of about BLOCK_BYTES of lines, each readable alone;
  `blocks` ([[byte offset, first line], ...]) says where they start (run_log_read reads them).
- Retention (--log-retention; None: keep): when a run starts, the log directory's day folders that ended longer ago
  than that are deleted.
- Folders are made 0750 and files 0640. Writing never fails the run: on an error the file stops, its status is
  failed, and stderr says why once.
"""

import contextlib
import dataclasses
import datetime
import gzip
import hashlib
import json
import logging
import os
import re
import shutil
import socket
import sys
import types

from streamwright.core.runtime.logs.context import context_value, stamp
from streamwright.core.runtime.logs.formatting import JsonFormatter
from streamwright.core.runtime.logs.lines import DEFAULT_MAX_CHARS, iso_time, utc_now
from streamwright.core.runtime.logs.redaction import mask_text

__all__ = ["BLOCK_BYTES", "DEFAULT_MAX_BYTES", "DEFAULT_RETENTION", "LOG_DIR_ENV", "RunLogFile", "RunLogSettings",
           "day_folder", "file_name", "prune_days", "safe_run_id"]

LOG_DIR_ENV = "STREAMWRIGHT_LOG_DIR"
MB = 1024 * 1024
DEFAULT_MAX_BYTES = 100 * MB
DEFAULT_RETENTION = datetime.timedelta(days=30)
BLOCK_BYTES = MB
_TAIL_SEGMENTS = 9                                # the last nine tenths of the cap, a tenth a segment
_SAFE_RUN_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_YEAR, _TWO = re.compile(r"^\d{4}$"), re.compile(r"^\d{2}$")
_DIR_MODE, _FILE_MODE = 0o750, 0o640


@dataclasses.dataclass(frozen=True)
class RunLogSettings:
    """Where runs write their log files, and how much of them is kept."""
    directory: str
    max_bytes: int = DEFAULT_MAX_BYTES                          # 0: no cap
    retention: datetime.timedelta | None = DEFAULT_RETENTION    # None: day folders are kept

    @classmethod
    def from_environ(cls, environ, *, directory=None, max_bytes=None, retention=None):
        """The settings of `directory` (default: STREAMWRIGHT_LOG_DIR in `environ`); None when there is none.
        `retention` of zero keeps the files."""
        found = str(directory or (environ or {}).get(LOG_DIR_ENV) or "").strip()
        if not found:
            return None
        return cls(os.path.abspath(os.path.expanduser(found)), DEFAULT_MAX_BYTES if max_bytes is None else max_bytes,
                   DEFAULT_RETENTION if retention is None else (retention or None))


def safe_run_id(run_id):
    """The run id as file names carry it: itself, or (other characters than A-Z a-z 0-9 _ -, or over 64 of them)
    h and a digest of it."""
    text = str(run_id)
    return text if _SAFE_RUN_ID.match(text) else "h" + hashlib.sha256(text.encode("utf-8")).hexdigest()[:20]


def file_name(job_name, run_id, started):
    """<job>.<run_id>.<time>.log: the time is the run's start, UTC (20261201T093015Z)."""
    return "%s.%s.%s.log" % (job_name, safe_run_id(run_id),
                             started.astimezone(datetime.UTC).strftime("%Y%m%dT%H%M%SZ"))


def day_folder(started):
    """YYYY/MM/DD of the run's start, UTC."""
    return started.astimezone(datetime.UTC).strftime("%Y/%m/%d")


def prune_days(directory, retention, now=None):
    """Deletes the day folders (YYYY/MM/DD) of `directory` that ended longer than `retention` ago, and the month and
    year folders that end before then and are empty; how many days."""
    if not retention:
        return 0
    cutoff, removed = (now or utc_now()) - retention, 0
    for year in _entries(directory, _YEAR):
        for month in _entries(os.path.join(directory, year), _TWO):
            folder = os.path.join(directory, year, month)
            for day in _entries(folder, _TWO):
                try:
                    ended = datetime.datetime(int(year), int(month), int(day), tzinfo=datetime.UTC)
                except ValueError:
                    continue
                if ended + datetime.timedelta(days=1) <= cutoff:
                    shutil.rmtree(os.path.join(folder, day), ignore_errors=True)
                    removed += 1
            if 1 <= int(month) <= 12 and _month_end(int(year), int(month)) <= cutoff:
                _remove_empty(folder)
        if datetime.datetime(int(year) + 1, 1, 1, tzinfo=datetime.UTC) <= cutoff:
            _remove_empty(os.path.join(directory, year))
    return removed


def _month_end(year, month):
    return datetime.datetime(year + month // 12, month % 12 + 1, 1, tzinfo=datetime.UTC)


def _entries(folder, pattern):
    try:
        return sorted(name for name in os.listdir(folder)
                      if pattern.match(name) and not os.path.islink(os.path.join(folder, name)))
    except OSError:
        return []


def _remove_empty(folder):
    with contextlib.suppress(OSError):            # not empty, or gone
        os.rmdir(folder)


def _make_folders(directory, folder):
    os.makedirs(directory, mode=_DIR_MODE, exist_ok=True)
    path = directory
    for part in folder.split("/"):
        path = os.path.join(path, part)
        with contextlib.suppress(FileExistsError):
            os.mkdir(path, _DIR_MODE)


def _open(path):
    return os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, _FILE_MODE)


def _write_all(fd, data):
    while data:
        data = data[os.write(fd, data):]


class RunLogFile:
    """One run's log file: open() when the run starts, close() when it ends; entry() and close() give the fields of its
    sw_run_logs row (record_run_log). `redact`: the run's Redactor, for lines no LogSetup scrubbed."""

    def __init__(self, settings, job_name, run_id, *, started=None, redact=None, max_chars=DEFAULT_MAX_CHARS):
        self.settings, self.job_name, self.run_id = settings, job_name, str(run_id)
        self.started_at = started or utc_now()
        self.host = socket.gethostname()
        self.folder = day_folder(self.started_at)
        self.base = os.path.join(settings.directory, *self.folder.split("/"),
                                 file_name(job_name, run_id, self.started_at))
        self.path = self.base                     # the file, as this host names it (.gz once closed)
        self._redact, self._max_chars = redact, max_chars
        self._writer, self._handler, self.error = None, None, None

    def open(self):
        """Prunes the old day folders, makes the file and takes the run's lines from now on; never raises."""
        try:
            prune_days(self.settings.directory, self.settings.retention)
            _make_folders(self.settings.directory, self.folder)
            self._writer = _Writer(self.base, self.settings.max_bytes)
        except OSError as exc:
            self.fail(exc)
            return self
        self._handler = _Handler(self)
        logging.getLogger().addHandler(self._handler)
        return self

    def entry(self):
        """The sw_run_logs fields while the run goes on: status writing (failed when the file could not be made)."""
        return {"host": self.host, "path": self.path, "status": "failed" if self.error else "writing",
                "started_at": self.started_at}

    def close(self):
        """Stops taking lines, makes <name>.log.gz and gives the final sw_run_logs fields; never raises."""
        handler, writer = self._handler, self._writer
        if handler is not None:
            logging.getLogger().removeHandler(handler)
            handler.acquire()                     # a line being written finishes first
            try:
                writer.close()
            finally:
                handler.release()
        entry = dict(self.entry(), finished_at=utc_now())
        if writer is None:
            return dict(entry, status="failed")
        entry.update(bytes=writer.bytes, error_count=writer.errors, warning_count=writer.warnings)
        try:
            stored, blocks, lines = _compress(writer, self._marker(writer))
        except OSError as exc:                    # the lines stay in <name>.log (and its segments)
            self.fail(exc)
            return dict(entry, status="failed")
        self.path += ".gz"
        status = "failed" if self.error else "cut" if writer.dropped_lines else "complete"
        return dict(entry, path=self.path, status=status, stored_bytes=stored, line_count=lines, blocks=blocks)

    def fail(self, error):
        """The file stops; stderr says why, once."""
        if self.error is None:
            self.error = error
            sys.stderr.write("streamwright: the run's log file %s stopped: %s\n" % (self.base, error))

    def clean(self, text):
        """`text` redacted (the run's Redactor) and with credentials masked by name."""
        return mask_text(self._redact(text) if self._redact is not None else text)

    def scrubbed(self, record):
        """The record, when a LogSetup scrubbed it; else a redacted and cut copy (other handlers keep theirs)."""
        if getattr(record, "streamwright_scrubbed", False):
            return record
        copy = logging.makeLogRecord(record.__dict__)
        try:
            message = copy.getMessage()
        except Exception:                         # arguments that do not fit the message: both are shown
            message = "%s %r" % (copy.msg, copy.args)
        message = self.clean(message)
        if self._max_chars and len(message) > self._max_chars:
            message = "%s... [truncated %d chars]" % (message[:self._max_chars], len(message) - self._max_chars)
        copy.msg, copy.args = message, ()
        if copy.exc_info and not copy.exc_text:
            copy.exc_text = logging.Formatter().formatException(copy.exc_info)
        copy.exc_info = None
        copy.exc_text = self.clean(copy.exc_text) if copy.exc_text else copy.exc_text
        copy.stack_info = self.clean(copy.stack_info) if copy.stack_info else copy.stack_info
        return copy

    def _marker(self, writer):
        if not writer.dropped_lines:
            return None
        text = ("%d line(s) (%d bytes) of this run's log were dropped here: it passed --log-max-size (%d bytes); the "
                "first tenth and the last lines are kept" % (writer.dropped_lines, writer.dropped_bytes,
                                                             self.settings.max_bytes))
        line = {"time": iso_time(utc_now()), "level": "WARNING", "logger": "streamwright.logs", "message": text,
                "request_id": self.run_id, "job": self.job_name}
        return (json.dumps(line) + "\n").encode("utf-8")


class _Handler(logging.Handler):
    """The run's lines (its request id) into its file: JSON lines, redacted and cut as stderr's."""

    def __init__(self, log_file):
        super().__init__(logging.NOTSET)
        self.log_file = log_file
        self.setFormatter(JsonFormatter(types.SimpleNamespace(redact=log_file.clean)))

    def filter(self, record):
        if not hasattr(record, "log_context"):    # made while no LogSetup's record factory was in effect
            stamp(record)
        return context_value(record, "request_id") == self.log_file.run_id and super().filter(record)

    def emit(self, record):
        writer = self.log_file._writer
        if writer is None or writer.error is not None:
            return
        try:
            line = (self.format(self.log_file.scrubbed(record)) + "\n").encode("utf-8", "replace")
        except Exception:                         # a line that cannot be made is left out
            return
        if not writer.write(line, record.levelno):
            self.log_file.fail(writer.error)


class _Writer:
    """
    The file's bytes and the run's counts: <name>.log, then (past a tenth of the cap) segments <name>.log.1, .2, ...,
    a tenth each, the oldest deleted once nine are kept.
    """

    def __init__(self, base, max_bytes):
        self.base, self.limit = base, max_bytes // 10 if max_bytes else 0
        self.fd = _open(base)
        self.segment = self.segment_bytes = self.segment_lines = 0
        self.kept = []                            # the tail segments: [number, bytes, lines]
        self.bytes = self.lines = self.errors = self.warnings = 0
        self.dropped_bytes = self.dropped_lines = 0
        self.error = None

    def write(self, line, level):
        """Writes a line (counted whatever happens); False once the file has stopped."""
        self.bytes, self.lines = self.bytes + len(line), self.lines + 1
        if level >= logging.ERROR:
            self.errors += 1
        elif level >= logging.WARNING:
            self.warnings += 1
        if self.error is not None:
            return False
        try:
            if self.limit and self.segment_bytes and self.segment_bytes + len(line) > self.limit:
                self._next_segment()
            _write_all(self.fd, line)
        except OSError as exc:
            self.error = exc
            return False
        self.segment_bytes, self.segment_lines = self.segment_bytes + len(line), self.segment_lines + 1
        return True

    def _next_segment(self):
        self._settle()
        os.close(self.fd)
        self.segment += 1
        self.fd = _open("%s.%d" % (self.base, self.segment))
        self.kept.append([self.segment, 0, 0])
        self.segment_bytes = self.segment_lines = 0
        while len(self.kept) > _TAIL_SEGMENTS:
            number, size, lines = self.kept.pop(0)
            self.dropped_bytes, self.dropped_lines = self.dropped_bytes + size, self.dropped_lines + lines
            os.remove("%s.%d" % (self.base, number))

    def _settle(self):
        if self.kept:
            self.kept[-1][1:] = [self.segment_bytes, self.segment_lines]

    def close(self):
        if self.fd is not None:
            self._settle()
            with contextlib.suppress(OSError):
                os.close(self.fd)
            self.fd = None

    def sources(self):
        """The files in order: <name>.log, then the segments kept."""
        return [self.base] + ["%s.%d" % (self.base, number) for number, _, _ in self.kept]


def _lines(writer, marker):
    for index, path in enumerate(writer.sources()):
        if index == 1 and marker:
            yield marker
        with open(path, "rb") as stream:
            for line in stream:
                yield line if line.endswith(b"\n") else line + b"\n"
    if marker and len(writer.sources()) == 1:
        yield marker


def _compress(writer, marker):
    """Writes <name>.log.gz from the writer's files (`marker` after the first, when lines were dropped) in blocks and
    deletes them: (its size, its blocks, its lines)."""
    target = writer.base + ".gz"
    part, blocks, pending = target + ".part", [], []
    offset = line_number = size = first = 0
    with os.fdopen(os.open(part, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, _FILE_MODE), "wb") as out:
        for line in _lines(writer, marker):
            first = line_number if not pending else first
            pending.append(line)
            size, line_number = size + len(line), line_number + 1
            if size >= BLOCK_BYTES:
                offset = _block(out, pending, blocks, offset, first)
                size = 0
        if pending:
            offset = _block(out, pending, blocks, offset, first)
        if not blocks:                            # no line: one empty block, so it is still a gzip file
            offset += out.write(gzip.compress(b"", mtime=0))
    os.replace(part, target)
    for path in writer.sources():
        with contextlib.suppress(OSError):
            os.remove(path)
    return offset, blocks, line_number


def _block(out, pending, blocks, offset, first):
    data = gzip.compress(b"".join(pending), compresslevel=6, mtime=0)
    out.write(data)
    blocks.append([offset, first])
    pending.clear()
    return offset + len(data)
