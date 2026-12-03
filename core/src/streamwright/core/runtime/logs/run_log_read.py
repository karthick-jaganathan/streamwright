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
A run's log file (run_file), read a page at a time, never whole. A finished file (<name>.log.gz) is read a gzip block
at a time (its `blocks`); one still being written (<name>.log, then its segments <name>.log.1, .2, ...) a window of
bytes at a time. A page is the file's last lines, or the lines before or after a cursor (opaque text): those of some
levels, of one batch (job_id), or holding a text, within a budget of bytes read.

- resolve(directory, entry, job_name, run_id): the file of a sw_run_logs row under `directory` (the log directory as
  this host sees it: its row's path ends YYYY/MM/DD/<job>.<run_id>.<time>.log[.gz], under the folder of the host that
  wrote it), or LogPathError: a path that does not end so for this run, or that leads out of the directory (a
  symlink).
- RunLogReader(path, blocks): page(...); chunks() and media_type for a download.
"""

import gzip
import json
import os
import re
from types import MappingProxyType

from streamwright.core.runtime.logs.run_file import safe_run_id

__all__ = ["LEVELS", "MAX_LINES", "LogPathError", "RunLogReader", "resolve"]

MAX_LINES = 500                                   # in a page
MAX_BYTES = 1024 * 1024                           # of lines in a page
SCAN_BYTES = 20 * 1024 * 1024                     # read for one page at most
LEVELS = MappingProxyType({"error": ("ERROR", "CRITICAL"), "warning": ("WARNING",), "info": ("INFO",),
                           "debug": ("DEBUG",)})
_WINDOW, _LONGEST = 256 * 1024, 8 * 1024 * 1024   # a window read backwards; past _LONGEST a line is cut there
_CHUNK = 64 * 1024
_PATH = re.compile(r"^\d{4}/\d{2}/\d{2}/[a-z0-9_.]+\.[A-Za-z0-9_-]{1,64}\.\d{8}T\d{6}Z\.log(\.gz)?$")
_CURSOR = re.compile(r"^([bf])([0-9]{1,9})\.([0-9]{1,13})$")


class LogPathError(ValueError):
    """The path of a run's log row is not one this host reads."""


def resolve(directory, entry, job_name, run_id):
    """The run's log file under `directory` (not checked to exist): LogPathError for a path that is not its own."""
    relative = "/".join(re.split(r"[\\/]", str(entry.get("path") or ""))[-4:])     # YYYY/MM/DD/<file>
    name = relative.rsplit("/", 1)[-1]
    if not _PATH.match(relative) or not name.startswith("%s.%s." % (job_name, safe_run_id(run_id))):
        raise LogPathError("%r is not a log file of run %s of %s" % (relative, run_id, job_name))
    root = os.path.realpath(directory)
    path = os.path.realpath(os.path.join(root, *relative.split("/")))
    if os.path.commonpath([root, path]) != root:
        raise LogPathError("%r leads out of the log directory" % relative)
    return path


class _Blocks:
    """A finished file: its gzip blocks, each read whole (about a megabyte) and split into lines. Positions are (block,
    line in it)."""
    kind = "b"

    def __init__(self, path, blocks):
        size = os.path.getsize(path)
        starts = [int(offset) for offset, _ in blocks] if blocks else [0]   # no index: the file is one block
        self.path, self.firsts = path, [int(line) for _, line in blocks] if blocks else [0]
        self.spans = list(zip(starts, [*starts[1:], size], strict=True))
        self._cached = (None, None)

    def lines(self, part):
        if self._cached[0] != part:
            start, end = self.spans[part]
            with open(self.path, "rb") as stream:
                stream.seek(start)
                data = gzip.decompress(stream.read(end - start)) if end > start else b""
            self._cached = (part, data.splitlines(keepends=True))
        return self._cached[1]

    def valid(self, position):
        return 0 <= position[0] < len(self.spans)

    def end(self):
        return len(self.spans) - 1, len(self.lines(len(self.spans) - 1))

    def backward(self, position):
        part, index = position
        while part >= 0:
            lines = self.lines(part)
            index = len(lines) if index is None else min(index, len(lines))
            while index > 0:
                index -= 1
                yield (part, index), lines[index], self.firsts[part] + index + 1     # line numbers start at 1
            part, index = part - 1, None

    def forward(self, position):
        part, index = position
        while part < len(self.spans):
            lines = self.lines(part)
            while index < len(lines):
                index += 1
                yield (part, index), lines[index - 1], self.firsts[part] + index
            part, index = part + 1, 0

    def chunks(self):
        yield from _file_chunks(self.path)


class _Files:
    """A file still being written: <name>.log, then its segments, each read a window at a time. Positions are (file
    number: 0 for <name>.log, n for segment n; byte offset). A line not ended yet is not read."""
    kind = "f"

    def __init__(self, path):
        if not os.path.isfile(path):
            raise FileNotFoundError(path)
        folder, base = os.path.split(path)
        numbers = sorted(int(name[len(base) + 1:]) for name in os.listdir(folder)
                         if name.startswith(base + ".") and name[len(base) + 1:].isdigit())
        self.path, self.numbers = path, [0, *numbers]

    def _file(self, number):
        return self.path if number == 0 else "%s.%d" % (self.path, number)

    def valid(self, position):
        return True                               # a segment dropped since: the nearest one kept

    def end(self):
        number = self.numbers[-1]
        return number, _ended(self._file(number))

    def backward(self, position):
        number, end = position
        for current in reversed([found for found in self.numbers if found <= number]):
            stop = end if current == number else None
            for offset, line in _backward(self._file(current), stop):
                yield (current, offset), line, None

    def forward(self, position):
        number, start = position
        for current in [found for found in self.numbers if found >= number]:
            for offset, line in _forward(self._file(current), start if current == number else 0):
                yield (current, offset), line, None

    def chunks(self):
        for number in self.numbers:
            yield from _file_chunks(self._file(number))


def _file_chunks(path):
    try:
        with open(path, "rb") as stream:
            while chunk := stream.read(_CHUNK):
                yield chunk
    except FileNotFoundError:                     # a segment dropped, or the run ended and compressed it, meanwhile
        return


def _ended(path):
    """The offset after the file's last complete line."""
    try:
        with open(path, "rb") as stream:
            size = stream.seek(0, os.SEEK_END)
            start = max(0, size - _WINDOW)
            stream.seek(start)
            data = stream.read(size - start)
    except FileNotFoundError:
        return 0
    cut = data.rfind(b"\n")
    return start + cut + 1 if cut >= 0 else (0 if start == 0 else size)


def _backward(path, end=None):
    """(offset, line) of the file's complete lines before `end` (default: its last complete line), newest first."""
    end = _ended(path) if end is None else end
    try:
        stream = open(path, "rb")                 # noqa: SIM115 (a generator holds it while it is read)
    except FileNotFoundError:
        return
    with stream:
        window = _WINDOW
        while end > 0:
            start = max(0, end - window)
            stream.seek(start)
            data = stream.read(end - start)
            if start > 0:                         # the window's first line may have begun before it
                cut = data.find(b"\n")
                if cut >= 0:
                    data, start = data[cut + 1:], start + cut + 1
                elif window < _LONGEST:           # a line longer than the window
                    window *= 2
                    continue
            lines, offset = data.splitlines(keepends=True), end
            for line in reversed(lines):
                offset -= len(line)
                yield offset, line
            end, window = start, _WINDOW


def _forward(path, start):
    """(offset after it, line) of the file's complete lines from `start`, oldest first."""
    try:
        stream = open(path, "rb")                 # noqa: SIM115 (a generator holds it while it is read)
    except FileNotFoundError:
        return
    with stream:
        stream.seek(start)
        offset = start
        for line in stream:
            if not line.endswith(b"\n"):          # still being written
                return
            offset += len(line)
            yield offset, line


def _entry(raw, number):
    text = raw.decode("utf-8", "replace").rstrip("\n")
    try:
        found = json.loads(text)
    except ValueError:
        found = None
    entry = found if isinstance(found, dict) else {"message": text}
    return dict(entry, line=number) if number is not None else entry


def _keep(levels, text, job_id):
    wanted = {name for level in levels for name in LEVELS[level]}
    text = text.lower() if text else None

    def keep(entry):
        if wanted and entry.get("level") not in wanted:
            return False
        if job_id and entry.get("job_id") != job_id:
            return False
        return not text or text in str(entry.get("message", "")).lower() or \
            text in str(entry.get("exception", "")).lower()
    return keep


class RunLogReader:
    """A run's log file (`path`: <name>.log.gz with its `blocks`, or <name>.log while written), a page at a time."""

    def __init__(self, path, blocks=None):
        if path.endswith(".gz"):
            self.source = _Blocks(path, blocks)
        else:
            try:
                self.source = _Files(path)
            except FileNotFoundError:             # the run ended and compressed it since its row was read
                self.source = _Blocks(path + ".gz", None)
        self.path = self.source.path
        self.media_type = "application/gzip" if self.source.kind == "b" else "application/x-ndjson"

    def _position(self, cursor):
        match = _CURSOR.match(cursor or "")
        if not match or match.group(1) != self.source.kind:
            return None
        position = (int(match.group(2)), int(match.group(3)))
        return position if self.source.valid(position) else None

    def _cursor(self, position):
        return None if position is None else "%s%d.%d" % (self.source.kind, position[0], position[1])

    def page(self, *, before=None, after=None, limit=200, levels=(), text=None, job_id=None, scan=SCAN_BYTES):
        """
        {lines: [the parsed JSON lines, oldest first; `line` its number in a finished file, from 1], before: the cursor
        of lines before them (None: the start), after: of lines after them, more: the budget ran out before `limit`
        lines were found, reset: the cursor is not one of this file (the run ended, say): the last lines instead}.
        Without a cursor: the last lines. `levels` (LEVELS' names), `text` and `job_id` keep the lines that match.
        """
        cursor = after if after is not None else before
        position = self._position(cursor) if cursor is not None else None
        reset = cursor is not None and position is None
        keep, limit = _keep(levels, text, job_id), max(1, min(int(limit), MAX_LINES))
        found, size, scanned, last, more = [], 0, 0, None, False
        forward = after is not None and not reset
        start = position if position is not None else self.source.end()
        walk = self.source.forward(start) if forward else self.source.backward(start)
        for at, raw, number in walk:
            last = at
            scanned += len(raw)
            entry = _entry(raw, number)
            if keep(entry):
                found.append(entry)
                size += len(raw)
            if len(found) >= limit or size >= MAX_BYTES or scanned >= scan:
                more = len(found) < limit and size < MAX_BYTES
                break
        else:
            last = None if not forward else last
        if forward:
            return {"lines": found, "before": cursor, "after": self._cursor(last or start), "more": more,
                    "reset": False}
        return {"lines": found[::-1], "before": self._cursor(last), "after": self._cursor(start), "more": more,
                "reset": reset}

    def chunks(self):
        """The file's bytes, a chunk at a time (a file being written: <name>.log and its segments, in order)."""
        return self.source.chunks()
