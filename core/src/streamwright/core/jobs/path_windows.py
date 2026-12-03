#!/usr/bin/env python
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
Date windows and newest folders in a file read's `path` (object.read on every file connector; the DuckDB and Spark
job engines). The placeholders are rendered before anything is listed, so only the window's folders or names are:

    {today}, {today-1d:%Y%m%d}, {now:%Y%m%d%H}   the batch time, with output file names' syntax (naming)
    {day:FORMAT}    with days: {last: N}                    one path per calendar day, today included (%Y%m%d)
    {hour:FORMAT}   with hours: {last: N}                   one path per hour, this hour included (%Y%m%d%H)
    {folder}        with folders: {newest: N, match: RE}    the N folders at that level whose names sort last

Times are the pinned batch time (a source run: its start) in the read's `timezone`, else the job's
runtime.timezone (a source run: the source's `timezone`), else UTC. A window path
that matches no file is empty, never an error. Any other `{...}` in a path is literal text. Pure: no listing here,
the engine passes `list_folders`.
"""

import dataclasses
import datetime
import re
from collections.abc import Callable, Iterable, Mapping
from types import MappingProxyType
from typing import Any

from streamwright.core.config.timezones import timezone_info, timezone_problem
from streamwright.core.io.listing import UNREADABLE_NAME
from streamwright.core.jobs import naming

__all__ = ["MAX_DAYS", "MAX_HOURS", "WINDOW_ARGUMENTS", "WindowPath", "expand_paths", "has_window", "read_paths",
           "window_problems"]

WINDOW_ARGUMENTS = ("days", "hours", "folders", "timezone")
MAX_DAYS, MAX_HOURS = 366, 744
_PLACEHOLDER = re.compile(r"\{(today|now|day|hour|folder)((?:[+-][0-9]{1,6}[smhdw])*)(?::([^{}]*))?\}")
_DEFAULTS = MappingProxyType({"today": "%Y%m%d", "now": "%Y%m%d%H%M%S", "day": "%Y%m%d", "hour": "%Y%m%d%H"})
_WINDOWS = MappingProxyType({"day": "days", "hour": "hours", "folder": "folders"})
_GLOB = re.compile(r"[*\[]")


@dataclasses.dataclass(frozen=True)
class WindowPath:
    """A path to list, and the day, hour or folder of its window (None: a path without one)."""
    path: str
    window: str | None = None


def _paths(path):
    return [path] if isinstance(path, str) else [item for item in path or () if isinstance(item, str)]


def has_window(arguments):
    """Whether a read uses a date placeholder or a window (days, hours, folders)."""
    return (any(arguments.get(key) is not None for key in ("days", "hours", "folders")) or
            any(_PLACEHOLDER.search(path) for path in _paths(arguments.get("path"))))


def _count(value, key, field, maximum):
    if not isinstance(value, Mapping) or set(value) - {field} or field not in value:
        return ["`%s` is {%s: N}" % (key, field)]
    number = value[field]
    if isinstance(number, bool) or not isinstance(number, int) or not 1 <= number <= maximum:
        return ["`%s.%s` is a whole number from 1 to %d" % (key, field, maximum)]
    return []


def _folders_problems(value):
    if not isinstance(value, Mapping) or set(value) - {"newest", "match"} or "newest" not in value:
        return ["`folders` is {newest: N, match: REGEX}"]
    problems = _count({"newest": value["newest"]}, "folders", "newest", 10000)
    if value.get("match") is not None:
        try:
            re.compile(str(value["match"]))
        except re.error as exc:
            problems.append("`folders.match` is not a regex: %s" % exc)
    return problems


def _placeholder_problems(path, used):
    problems = []
    for match in _PLACEHOLDER.finditer(path):
        name, offsets, fmt = match.groups()
        used.add(name)
        where = "path %r {%s}" % (path, match.group(0)[1:-1])
        if name in _WINDOWS and offsets:
            problems.append("%s: a window's {%s} takes no offset" % (where, name))
        if name == "folder":
            if fmt is not None:
                problems.append("%s: {folder} takes no format" % where)
            before, after = path[:match.start()], path[match.end():]
            if (before and not before.endswith("/")) or (after and not after.startswith("/")):
                problems.append("%s: {folder} is a whole folder name (between /)" % where)
            if _GLOB.search(before):
                problems.append("%s: the folders are listed under a fixed prefix (no * or [ before {folder})" % where)
        elif fmt is not None:
            try:
                naming.check_format(fmt, where)
            except naming.NamingError as exc:
                problems.append(str(exc))
    if sum(1 for match in _PLACEHOLDER.finditer(path) if match.group(1) == "folder") > 1:
        problems.append("path %r: {folder} at most once" % path)
    return problems


def window_problems(arguments):
    """The problems of a read's date placeholders and windows (empty when it has none)."""
    if not has_window(arguments) and arguments.get("timezone") is None:
        return []
    used, problems = set(), []
    for path in _paths(arguments.get("path")):
        problems.extend(_placeholder_problems(path, used))
    windows = [key for key in ("days", "hours", "folders") if arguments.get(key) is not None]
    if len(windows) > 1:
        problems.append("%s: one window per read" % " and ".join("`%s`" % key for key in windows))
    for name, key in _WINDOWS.items():
        if name in used and arguments.get(key) is None:
            problems.append("{%s} in `path` needs `%s`" % (name, key))
        if arguments.get(key) is not None and name not in used:
            problems.append("`%s` needs {%s} in `path`" % (key, name))
    if arguments.get("days") is not None:
        problems.extend(_count(arguments["days"], "days", "last", MAX_DAYS))
    if arguments.get("hours") is not None:
        problems.extend(_count(arguments["hours"], "hours", "last", MAX_HOURS))
    if arguments.get("folders") is not None:
        problems.extend(_folders_problems(arguments["folders"]))
    if arguments.get("timezone") is not None:
        problem = timezone_problem(arguments["timezone"])
        if problem:
            problems.append("`timezone`: " + problem)
    return problems


def _render(path, when, name=None, value=None):
    """`path` with its placeholders rendered: the window's `name` from `value`, the others from `when`."""
    def one(match):
        placeholder, offsets, fmt = match.groups()
        if placeholder == "folder":
            return value
        base = value if placeholder == name else when
        if placeholder in _WINDOWS and base is when:
            raise ValueError("{%s} in path %r has no window" % (placeholder, path))
        return naming.render_format(fmt or _DEFAULTS[placeholder], naming.shift(base, offsets))
    return _PLACEHOLDER.sub(one, path)


def _days(when, count):
    midnight = when.replace(hour=0, minute=0, second=0, microsecond=0)
    return [midnight - datetime.timedelta(days=back) for back in reversed(range(count))]


def _hours(when, count):
    start = when.replace(minute=0, second=0, microsecond=0).astimezone(datetime.UTC)
    return [(start - datetime.timedelta(hours=back)).astimezone(when.tzinfo) for back in reversed(range(count))]


def _newest(names, folders):
    """The newest `folders.newest` of `names` that match: a name a glob or a path would misread is never picked."""
    pattern = re.compile(str(folders["match"])) if folders.get("match") is not None else None
    kept = sorted({name for name in names if name not in (".", "..") and not UNREADABLE_NAME.search(name)
                   and "/" not in name and (pattern is None or pattern.fullmatch(name))}, reverse=True)
    return sorted(kept[:int(folders["newest"])])


def expand_paths(paths: Iterable[str], arguments: Mapping[str, Any], *, batch_ts: Any, timezone: str | None = None,
                 list_folders: Callable[[str], Iterable[str]] | None = None,
                 chosen: dict[str, list[str]] | None = None) -> list[WindowPath]:
    """
    The paths a read lists, in order: each of `paths` with its placeholders rendered, once per day, hour or folder of
    its window. `batch_ts`: the pinned batch time; `timezone`: the job's (the read's own `timezone` wins);
    `list_folders(prefix)`: the names of the folders right under `prefix` (for {folder}); `chosen`: {prefix: names}
    already picked for this read (a replay reads them again), filled in here on first use.
    """
    when = naming.as_datetime(batch_ts, "batch_ts").astimezone(timezone_info(arguments.get("timezone") or timezone))
    chosen = {} if chosen is None else chosen
    found, seen = [], set()
    for path in paths:
        names = {match.group(1) for match in _PLACEHOLDER.finditer(path)}
        if "day" in names:
            values = [(value, naming.render_format("%Y-%m-%d", value)) for value in _days(
                when, int(arguments["days"]["last"]))]
            name = "day"
        elif "hour" in names:
            values = [(value, naming.render_format("%Y-%m-%dT%H", value)) for value in _hours(
                when, int(arguments["hours"]["last"]))]
            name = "hour"
        elif "folder" in names:
            prefix = _render(path[:path.index("{folder}")], when)
            if prefix not in chosen:
                if list_folders is None:
                    raise ValueError("{folder} needs the folders listed: this engine cannot")
                chosen[prefix] = _newest(list_folders(prefix), arguments["folders"])
            values, name = [(folder, folder) for folder in chosen[prefix]], "folder"
        else:
            values, name = [(None, None)], None
        for value, label in values:
            rendered = _render(path, when, name, value)
            if rendered not in seen:
                seen.add(rendered)
                found.append(WindowPath(rendered, label))
    return found


def read_paths(arguments: Mapping[str, Any], *, batch_ts: Any = None, timezone: str | None = None,
               list_folders: Callable[[str], Iterable[str]] | None = None) -> list[WindowPath]:
    """A read's `path` (text or a list) as WindowPaths: as given, or expand_paths' when it has a window (`batch_ts`
    None: now)."""
    paths = _paths(arguments.get("path"))
    if not has_window(arguments):
        return [WindowPath(path) for path in paths]
    return expand_paths(paths, arguments, batch_ts=batch_ts or datetime.datetime.now(datetime.UTC),
                        timezone=timezone, list_folders=list_folders)
