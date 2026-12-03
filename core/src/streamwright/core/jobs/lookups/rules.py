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

"""The rule tables of spec.lookups, an input's `lookup:` and runtime.fan_out (so the JSON schema has them), and the
checks the tables cannot express (what a binding names, fan_out's list and scope, a listing's path and pattern)."""

import re

from streamwright.core.jobs.fields import Field
from streamwright.core.jobs.lookups.extract import FORMATS
from streamwright.core.jobs.lookups.levels import references
from streamwright.core.jobs.lookups.listing import DEFAULT_MAX_FILES, FILE_COLUMNS, modified_after
from streamwright.core.jobs.lookups.providers import KINDS, TRANSFORM_KINDS
from streamwright.core.jobs.lookups.resolver import FAN_OUT_DEFAULTS, MAX_FAN_OUT_LEVELS, fan_out_levels, lookup_level
from streamwright.core.jobs.lookups.work import SCOPE_EXAMPLE, SCOPE_MISSES
from streamwright.core.jobs.path_windows import has_window, window_problems
from streamwright.core.jobs.refs import MOUSTACHE
from streamwright.core.jobs.state.url import missing_driver
from streamwright.core.jobs.step_log import STEP_LOG_FIELD

__all__ = ["FAN_OUT_FIELD", "INPUT_LOOKUP_FIELD", "LOOKUPS_FIELD", "WORK_FIELD", "check_lookup_drivers",
           "check_lookup_warnings", "check_lookups", "is_many"]

_TEXT = Field("string")
_FORMAT = Field("string", enum=FORMATS, default="auto",
                description="auto: JSON when it is JSON (a JSON string holding JSON is unwrapped), else text; text: "
                            "never parsed; json; json_string: JSON serialized in a JSON string")
_TIMEOUT = Field(("number", "string"), default="30s", description="seconds, or 30s, 5m: the command is killed after")
_ARGV = Field("array", min_items=1, items=_TEXT,
              description="the program and its arguments (no shell); {{ config.* }}, {{ secrets.* }} and the fan_out "
                          "item's {{ <as>.* }} are rendered; pass sensitive values on stdin, not here")

INPUT_LOOKUP_FIELD = Field("object", fields={
    "from": Field("string", required=True, description="a lookup of spec.lookups, or the fan_out item (its `as`)"),
    "field": Field("string", description="a dot path or column in its value (credentials.clientId, items[0].id); "
                                         "default: the whole value"),
}, description="where the input's value comes from when it is not given explicitly (--set, --config, --secrets, "
               "STREAMWRIGHT_SECRET_*)")

_TRANSFORM = Field("object", fields={
    "type": Field("string", required=True, enum=TRANSFORM_KINDS),
    "format": _FORMAT,
}, discriminator="type", variants={
    "function": {"function": Field("string", required=True, description="module:function"),
                 "arguments": Field("object", description="keyword arguments; {{ row.COLUMN }} is the row's column")},
    "command": {"command": _ARGV, "stdin": Field("string", description="written to the command's stdin, e.g. "
                                                                       "{{ row.encrypted_token }}"),
                "timeout": _TIMEOUT},
    "builtin": {"apply": Field("string", required=True, enum=("base64", "base64url", "hex", "json")),
                "value": Field("string", required=True, description="e.g. {{ row.b64_secret }}")},
}, description="a value computed from each row (decrypt, decode); runs when the row is used, its input and output "
               "masked")

LOOKUPS_FIELD = Field("object", values=Field("object", fields={
    "type": Field("string", required=True, enum=KINDS),
    "format": _FORMAT,
}, discriminator="type", variants={
    "database": {
        "connection": Field("string", required=True, description="a postgres, mysql, duckdb or sqlite connection"),
        "query": Field("string", required=True,
                       description=":name parameters are bound; a list expands to (?, ?, ...) for IN, a missing one "
                                   "binds NULL"),
        "params": Field("object", description="name -> value, e.g. {{ config.client_id }}"),
        "rows": Field("string", enum=("one", "many"), default="one",
                      description="one: exactly one row; many: a list of rows (for runtime.fan_out.over)"),
        "secret_fields": Field("array", items=_TEXT, description="columns masked as soon as they are read"),
        "transforms": Field("object", values=_TRANSFORM),
    },
    "command": {"command": _ARGV, "stdin": _TEXT, "timeout": _TIMEOUT},
    "function": {"function": Field("string", required=True, description="module:function, called with arguments"),
                 "arguments": Field("object")},
    "aws_secretsmanager": {"secret_id": Field("string", required=True), "region": _TEXT},
    "files": {
        "connection": Field("string", required=True,
                            description="a connection whose connector holds files (it lists them)"),
        "path": Field("string", required=True,
                      description="a file or glob in the connection's roots (relative to the first), as a read's "
                                  "path: with {day}, {hour}, {folder} or {today}; {{ row.* }} with for_each"),
        "days": Field("object", fields={"last": Field("integer", minimum=1, required=True)},
                      description="{last: N}: {day:FORMAT} is each of the last N days, today included"),
        "hours": Field("object", fields={"last": Field("integer", minimum=1, required=True)},
                       description="{last: N}: {hour:FORMAT} is each of the last N hours"),
        "folders": Field("object", fields={"newest": Field("integer", minimum=1, required=True), "match": _TEXT},
                         description="{newest: N, match: REGEX}: {folder} is each of the N folders whose names sort "
                                     "last"),
        "timezone": Field("string", description="the time zone of the path's dates (default: runtime.timezone)"),
        "path_pattern": Field("string", description="a regex over each file's path: its named groups become "
                                                    "columns (null when it does not match)"),
        "for_each": Field("string", description="a rows: many lookup: one listing per row, {{ row.COLUMN }} in path "
                                                "and the row's columns on each file"),
        "modified_after": Field(("string", "number"),
                                description="only files modified after this: a duration (30d, 12h) or an ISO time"),
        "max_files": Field("integer", minimum=1, default=DEFAULT_MAX_FILES,
                           description="the most files one listing keeps: more fails the lookup (never a silent cut)"),
        "sql": Field("string", description="a SELECT over the table `files` that shapes the listing; :name parameters "
                                           "come from params"),
        "params": Field("object", description="name -> value of the sql's :name parameters (a list after IN expands), "
                                              "e.g. {{ config.account_ids }}"),
    },
    "sql": {
        "tables": Field("array", required=True, min_items=1, items=_TEXT,
                        description="the lookups (rows) the query reads, each a table named after it"),
        "query": Field("string", required=True,
                       description="DuckDB SQL over the tables, in memory (no files, no network); :name "
                                   "parameters are bound"),
        "params": Field("object", description="name -> value, e.g. {{ config.client_id }}"),
        "rows": Field("string", enum=("one", "many"), default="one",
                      description="one: exactly one row; many: a list of rows (for runtime.fan_out.over)"),
        "log": Field("object", fields={**STEP_LOG_FIELD.fields, "sql": Field(
            "string", description="a SELECT over the same tables (default: the query's rows)")},
            description="log rows once the lookup runs (streamwright.lookups): `lookup <name>: <message>` per row, "
                        "up to max_rows, e.g. the feeds skipped"),
    },
}), description="values fetched at run time, before anything connects; command and function lookups and transforms "
                "need --allow-lookup-exec")

def _fan_out_field(levels, outer=None):
    """runtime.fan_out (`outer`: the item name of the level above, for a nested one), nesting `levels` deep."""
    fields = {
        "over": Field("string", required=True,
                      description="a rows: many lookup, or a list input of spec.config" + (
                          "; it may read the %s item ({{ <as>.COLUMN }}, tables, for_each): listed once per it"
                          % outer if outer else "")),
        "as": Field("string", pattern=r"^[A-Za-z_][A-Za-z0-9_]*$", default=FAN_OUT_DEFAULTS["as"],
                    description="the item's name: inputs bind it with lookup: {from: <as>, field: COLUMN}"),
        "key": Field("string", description="the row's column that names an item (default: its first column)"),
        "concurrency": Field("integer", minimum=1, default=1, description=(
            "items at once per %s item" % outer if outer else "items at once (--fan-out-concurrency)")),
        "concurrency_per": Field("object", values=Field("integer", minimum=1),
                                 description="{column: N}: at most N items at once per value of the item's column "
                                             "(e.g. manager_id: 1); a NULL value is not limited by it"),
        "on_failure": Field("string", enum=("continue", "stop"), default="continue",
                            description="continue: the other items still run; stop: no new item after a failure"),
        "on_empty": Field("string", enum=("fail", "skip"), default="fail", description=(
            "no item: fail or skip the %s item" % outer if outer else "no item: fail (exit 1) or skip (exit 0)")),
    }
    if levels > 1:
        fields["fan_out"] = _fan_out_field(levels - 1, "outer")
    return Field("object", fields=fields, description=(
        "per item of the level above, the items of this level (feeds per account), each run as a pass - or as a "
        "level of its own" if outer else
        "run the whole job once per item (account): its lookups, connections, steps, outputs and state; a nested "
        "fan_out runs, per item, the items of its own `over` instead (feeds per account); runtime.state.scope must "
        "name the innermost item, so each pass keeps its own history (runtime.state.lease may lock an outer one)"))


FAN_OUT_FIELD = _fan_out_field(MAX_FAN_OUT_LEVELS)


def _each_field(levels, outer=None):
    """fan_out.each (`outer`: the item name of the level above), nesting `levels` deep."""
    fields = dict(_fan_out_field(1, outer).fields)
    fields.update(
        {"as": Field("string", required=True, pattern=r"^[A-Za-z_][A-Za-z0-9_]*$",
                     description="the item's name: steps, connections, outputs and runtime settings read its columns "
                                 "as {{ <as>.COLUMN }} (a secret_fields or transforms column as a secret)"),
         "over": Field(("string", "object"), required=True, description=(
             "its items: a lookup with rows: many, inline or by name, or a list input of spec.config" + (
                 "; it may read the %s item ({{ <as>.COLUMN }}, tables, for_each): listed once per it" % outer
                 if outer else ""))),
         "lookups": Field("object", values=LOOKUPS_FIELD.values,
                          description="looked up once per item, before the level below (or its pass)")})
    if levels > 1:
        fields["each"] = _each_field(levels - 1, "outer")
    return Field("object", fields=fields, description=(
        "per item of the level above, a level of items (feeds per account)" if outer else
        "a level of items (accounts): the whole job runs once per item of the innermost level, a pass"))


WORK_FIELD = Field("object", fields={
    "lookups": Field("object", values=LOOKUPS_FIELD.values, description="looked up once per run, before the items"),
    "each": _each_field(MAX_FAN_OUT_LEVELS),
}, description="the work: run-wide lookups, then levels of items (each); runtime.state.scope names the innermost item "
               "so each pass keeps its own history (runtime.state.lease may lock an outer one)")


def check_lookup_drivers(job):
    """The database lookups whose connection's driver is not installed here, as (path, message)."""
    spec = job.get("spec") if isinstance(job.get("spec"), dict) else {}
    lookups = spec.get("lookups") if isinstance(spec.get("lookups"), dict) else {}
    connections = job.get("connections") if isinstance(job.get("connections"), dict) else {}
    found = []
    for name, lookup in lookups.items():
        if not isinstance(lookup, dict) or lookup.get("type") != "database":
            continue
        connection = connections.get(lookup.get("connection"))
        problem = missing_driver(connection.get("provider")) if isinstance(connection, dict) else None
        if problem:
            found.append((("lookups", name, "connection"), "lookup %r opens connection %r (provider %s): %s" % (
                name, lookup["connection"], connection["provider"], problem)))
    return found


def is_many(spec):
    """Whether a lookup gives rows (a files listing, or rows: many) rather than one value."""
    return isinstance(spec, dict) and (spec.get("type") == "files" or spec.get("rows") == "many")


def _files_problems(name, spec, lookups):
    found = []
    over = spec.get("for_each")
    if over is not None and (over == name or not is_many(lookups.get(over))):
        found.append(("for_each", "%r is not another rows: many or files lookup" % (over,)))
    if "{{ row." in str(spec.get("path")) and over is None:
        found.append(("path", "{{ row.* }} needs for_each"))
    found.extend(("path", text) for text in window_problems(
        {key: spec.get(key) for key in ("path", "days", "hours", "folders", "timezone")}))
    if spec.get("path_pattern") is not None:
        try:
            groups = set(re.compile(str(spec["path_pattern"])).groupindex)
        except re.error as exc:
            found.append(("path_pattern", "not a regular expression: %s" % exc))
        else:
            taken = groups & {*(column for column, _ in FILE_COLUMNS), "day", "hour"}
            if taken:
                found.append(("path_pattern", "group(s) %s name a listing column" % ", ".join(sorted(taken))))
    try:
        modified_after(spec.get("modified_after"))
    except ValueError as exc:
        found.append(("modified_after", str(exc)))
    if spec.get("params") is not None and not spec.get("sql"):
        found.append(("params", "params are the :name parameters of its sql: the lookup has no sql"))
    return found


def _sql_problems(name, spec, lookups, items):
    found = []
    for table in spec.get("tables") or ():
        if table == name or (table not in lookups and table not in items):
            found.append(("tables", "%r is not another lookup%s" % (table, " or a fan_out item" if items else "")))
    return found


def check_lookup_warnings(job):
    """
    Warnings about spec.lookups and runtime.fan_out, as (path, message): a files lookup that lists everything under its
    path; a nested level whose items are the same for every outer item; a scope that names no input of an outer item.
    """
    spec = job.get("spec") if isinstance(job.get("spec"), dict) else {}
    lookups = spec.get("lookups") if isinstance(spec.get("lookups"), dict) else {}
    found = [(("lookups", name, "path"), "lookup %r lists every file under its path on every run: past max_files "
              "(%s) it fails; add a date window ({day} with days) or modified_after" % (
                  name, lookup.get("max_files") or DEFAULT_MAX_FILES))
             for name, lookup in lookups.items() if isinstance(lookup, dict) and lookup.get("type") == "files"
             and lookup.get("modified_after") is None and not has_window(lookup)]
    runtime = job.get("runtime") if isinstance(job.get("runtime"), dict) else {}
    levels = fan_out_levels(runtime.get("fan_out"))
    names = tuple(level["as"] for level in levels)
    for depth, level in enumerate(levels[1:], 1):
        if level["over"] in lookups and lookup_level(level["over"], lookups, spec, names) < depth:
            found.append((_fan_out_path(depth, "over"), "lookup %r reads no %s: every %s gets the same %s(s)" % (
                level["over"], names[depth - 1], names[depth - 1], level["as"])))
    named = _scope_items(spec, runtime, names)
    for name in names[:-1]:
        if names[-1] in named and name not in named:
            found.append((("runtime", "state", "scope"), "the scope %s: two %ss' passes with the same %s would "
                          "share a scope" % (SCOPE_MISSES % {"item": name}, name, names[-1])))
    return found


def check_lookups(job):
    """Problems of spec.lookups, inputs' `lookup:` and runtime.fan_out, as (path, message)."""
    spec = job.get("spec") if isinstance(job.get("spec"), dict) else {}
    lookups = spec.get("lookups") if isinstance(spec.get("lookups"), dict) else {}
    runtime = job.get("runtime") if isinstance(job.get("runtime"), dict) else {}
    levels = fan_out_levels(runtime.get("fan_out") if isinstance(runtime.get("fan_out"), dict) else None)
    names = tuple(level["as"] for level in levels)
    found = []
    for name, lookup in lookups.items():
        if isinstance(lookup, dict) and lookup.get("type") in ("files", "sql"):
            problems = _files_problems(name, lookup, lookups) if lookup["type"] == "files" else _sql_problems(
                name, lookup, lookups, names)
            found.extend((("lookups", name, key), text) for key, text in problems)
    for section in ("config", "secrets"):
        for name, definition in (spec.get(section) or {}).items():
            binding = definition.get("lookup") if isinstance(definition, dict) else None
            if not isinstance(binding, dict) or binding.get("from") in names:
                continue
            source = binding.get("from")
            if source == FAN_OUT_DEFAULTS["as"] and source not in lookups:
                found.append(((section, name, "lookup", "from"), "%r is the fan_out item: declare runtime.fan_out"
                              % source))
            elif source not in lookups:
                found.append(((section, name, "lookup", "from"), "no lookup %r in spec.lookups" % source))
            elif is_many(lookups[source]):
                found.append(((section, name, "lookup", "from"), "lookup %r gives rows: only runtime.fan_out, a "
                                                                 "sql lookup or a for_each can use them" % source))
    for depth, level in enumerate(levels):
        found.extend(_fan_out_problems(depth, level, names, spec, lookups))
    if levels:
        found.extend(_state_store_problems(job, spec, lookups, names))
    if levels and names[-1] not in _scope_items(spec, runtime, names):
        found.append((("runtime", "state", "scope"), "with fan_out, the scope must name the %s (e.g. %s): else every "
                      "pass shares one scope; to lock a coarser level, set runtime.state.lease" % (
                          "innermost item" if len(levels) > 1 else "item", SCOPE_EXAMPLE % {"item": names[-1]})))
    return found


def _state_store_problems(job, spec, lookups, names):
    """runtime.state's store is the run's: where it is reads no input of a fan_out item."""
    state = ((job.get("runtime") or {}).get("state")) if isinstance(job.get("runtime"), dict) else None
    state = state if isinstance(state, dict) else {}
    connection = (job.get("connections") or {}).get(state.get("connection")) if isinstance(
        state.get("connection"), str) and isinstance(job.get("connections"), dict) else None
    definitions = {section: spec.get(section) if isinstance(spec.get(section), dict) else {} for section in
                   ("config", "secrets")}
    found = []
    for section, path in references([state.get("sqlite"), state.get("schema"), connection]):
        definition = definitions.get(section, {}).get(path.split(".")[0])
        binding = definition.get("lookup") if isinstance(definition, dict) else None
        if isinstance(binding, dict) and lookup_level(binding.get("from"), lookups, definitions, names) > 0:
            found.append((("runtime", "state"), "the state store reads %s.%s, an input of each fan_out item: one "
                          "store serves the whole run" % (section, path.split(".")[0])))
    return found


def _fan_out_path(depth, key):
    return ("runtime", *("fan_out",) * (depth + 1), key)


def _scope_items(spec, runtime, names):
    """The fan_out items the scope names: those an input it reads ({{ config.NAME }}) is bound to."""
    scope = str(((runtime.get("state") or {}).get("scope")) or "")
    config = spec.get("config") if isinstance(spec.get("config"), dict) else {}
    found = set()
    for expr in MOUSTACHE.findall(scope):
        definition = config.get(expr.strip().split(".", 1)[1]) if expr.strip().startswith("config.") else None
        binding = definition.get("lookup") if isinstance(definition, dict) else None
        if isinstance(binding, dict) and binding.get("from") in names:
            found.add(binding["from"])
    return found


def _fan_out_problems(depth, level, names, spec, lookups):
    """One level's problems: its `as`, `over` (and what it reads), `key` and column caps."""
    found, over, item = [], level.get("over"), level["as"]
    if item in names[:depth]:
        found.append((_fan_out_path(depth, "as"), "%r names an outer level's item too" % item))
    if item in lookups:
        found.append((_fan_out_path(depth, "as"), "%r is a lookup's name too" % item))
    for source in _sources(over, lookups):
        if level.get("key") and level["key"] in ((lookups.get(source) or {}).get("secret_fields") or ()):
            found.append((_fan_out_path(depth, "key"), "%r is a secret field of lookup %r: it would show in every "
                                                       "log line" % (level["key"], source)))
    config = spec.get("config") if isinstance(spec.get("config"), dict) else {}
    is_list = (config.get(over) or {}).get("type") == "list" if isinstance(config.get(over), dict) else False
    if over in lookups and not is_many(lookups[over]):
        found.append((_fan_out_path(depth, "over"), "lookup %r needs rows: many" % over))
    elif over not in lookups and not is_list:
        found.append((_fan_out_path(depth, "over"), "%r is neither a lookup nor a list input" % over))
    elif over in lookups and lookup_level(over, lookups, spec, names) > depth:
        deepest = names[lookup_level(over, lookups, spec, names) - 1]
        found.append((_fan_out_path(depth, "over"), "lookup %r reads the %s item: the items of a level can read only "
                                                    "the items of the levels above it" % (over, deepest)))
    if level.get("concurrency_per") and over not in lookups:
        found.append((_fan_out_path(depth, "concurrency_per"), "caps per column need the rows of a lookup (`over` "
                                                               "is a list input)"))
    return found


def _sources(name, lookups, seen=()):
    """`name` and the lookups whose rows reach it through sql tables (their secret_fields may)."""
    spec = lookups.get(name)
    tables = [table for table in (spec.get("tables") or ()) if table in lookups and table not in seen] \
        if isinstance(spec, dict) and spec.get("type") == "sql" else []
    return [name, *(found for table in tables for found in _sources(table, lookups, (*seen, name)))]
