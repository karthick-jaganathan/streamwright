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
The parts of a source that are a job's (config.job_view), checked with the DuckDB jobs' rule tables: `connections`
(the databases its lookups query and its state store lives in), spec.lookups with the inputs' `lookup:` bindings, and
source.yaml's runtime.state. Their `{{ config.NAME }}` and `{{ secrets.NAME }}` are the jobs' references (no
filters); a secret goes only in a connection's credential keys (password, dsn) or a lookup.
"""

import copy
import re
from types import MappingProxyType

from streamwright.core.config.job_view import job_view
from streamwright.core.jobs.check.rules import JOB_NAME_PATTERN
from streamwright.core.jobs.duckdb.loading import load_adapters
from streamwright.core.jobs.fields import Field, check_field, json_schema_of
from streamwright.core.jobs.locking import MAX_SCOPE_LENGTH, STATE_FIELDS
from streamwright.core.jobs.lookups.providers import SQL_PROVIDERS
from streamwright.core.jobs.lookups.rules import INPUT_LOOKUP_FIELD, LOOKUPS_FIELD, check_lookup_drivers, check_lookups
from streamwright.core.jobs.refs import INPUT_REF, references, walk_strings
from streamwright.core.jobs.state.dialects import DEFAULT_SCHEMA
from streamwright.core.validation.checker import ERROR, WARNING
from streamwright.core.validation.vocabulary import NAME_PATTERN

__all__ = ["STATE_FIELD", "extend_schema", "job_part_inputs", "job_part_problems"]

_SECRET_REF = re.compile(r"^\{\{\s*secrets\.[A-Za-z_][A-Za-z0-9_]*\s*\}\}$")
_FILE_PROVIDERS = ("sqlite",)                 # no adapter: the file is opened through the state store's driver
_ENGINE_CATALOG = "duckdb"                    # a job's own session holds its catalog: no store of a source's
_SOURCE_LOOKUPS = ("database", "command", "function", "aws_secretsmanager", "sql")   # a listing of files is a job's
_DATABASE_CREDENTIALS = frozenset({"password", "dsn"})    # a database's, while its connector is not installed
_CREDENTIAL_PARTS = ("password", "passwd", "pwd", "secret", "token")
_FILE_FIELDS = MappingProxyType({"path": Field("string", required=True,
                                              description="the database file, relative to the source's folder")})

STATE_FIELD = Field("object", fields={
    "sqlite": Field("string", description="a SQLite file, relative to the source's folder ({{ config.NAME }} "
                                          "allowed); while it is not there, runs keep their bookmarks as without "
                                          "runtime.state (apply_migrations creates it)"),
    "connection": Field("string", description="a connection of `connections` whose provider holds state"),
    "schema": Field("string", default=DEFAULT_SCHEMA, description="the connection's schema of the state tables"),
    "scope": Field("string", description="the bookmarks' scope: runs of one scope resume from each other's "
                                         "bookmarks and one runs at a time, e.g. account:{{ config.account_id }}"),
    "apply_migrations": STATE_FIELDS["apply_migrations"],
}, description="Where the runs' bookmarks, history and lease are kept (as a DuckDB job's); without it a run keeps "
               "its bookmarks in a file (--state FILE)")


def _connection_field(adapters):
    variants = {provider: dict(adapters[provider].connection_fields if provider in adapters else _FILE_FIELDS)
                for provider in SQL_PROVIDERS if provider in adapters or provider in _FILE_PROVIDERS}
    return Field("object", fields={"provider": Field("string", required=True, enum=SQL_PROVIDERS)},
                 discriminator="provider", variants=variants,
                 description="A database its lookups query or its state store lives in")


def _adapters(connections):
    providers = sorted({conn.get("provider") for conn in connections.values() if isinstance(conn, dict)
                        and conn.get("provider") in SQL_PROVIDERS and conn.get("provider") not in _FILE_PROVIDERS})
    return load_adapters(providers) if providers else ({}, {})


def job_part_problems(source):
    """[(severity, code, path, message)] of the source's connections, lookups and runtime.state."""
    spec = source.get("spec") if isinstance(source.get("spec"), dict) else {}
    runtime = source.get("runtime") if isinstance(source.get("runtime"), dict) else {}
    raw = {"connections": source.get("connections"), "lookups": spec.get("lookups"), "state": runtime.get("state")}
    if all(value is None for value in raw.values()) and not _bound_inputs(spec):
        return []
    if raw["connections"] is not None and not isinstance(raw["connections"], dict):
        return [(ERROR, "bad-type", ("connections",), "expected a mapping of connection names")]
    view = job_view(source)
    state = view["runtime"].get("state") or {}
    adapters, missing = _adapters(view["connections"])
    found = []
    for name, connection in view["connections"].items():
        found.extend(_connection_problems(name, connection, adapters, missing, name == state.get("connection")))
    found.extend(_lookup_problems(view, raw["lookups"]))
    found.extend(_state_problems(view, raw["state"], adapters, missing))
    found.extend(_reference_problems(view))
    used = {lookup.get("connection") for lookup in (view["spec"].get("lookups") or {}).values()
            if isinstance(lookup, dict)} | {state.get("connection")}
    found.extend((WARNING, "unused-connection", ("connections", name), "connection %r is used by no lookup nor "
                  "runtime.state" % name) for name in view["connections"] if name not in used)
    return found


def _bound_inputs(spec):
    return any(isinstance(inputs, dict) and any(isinstance(definition, dict) and "lookup" in definition
                                                for definition in inputs.values())
               for inputs in (spec.get("config"), spec.get("secrets")))


def _connection_problems(name, connection, adapters, missing, holds_state):
    path = ("connections", name)
    if not isinstance(connection, dict):
        return [(ERROR, "bad-type", path, "expected a mapping (provider and its keys)")]
    provider = connection.get("provider")
    adapter = adapters.get(provider)
    if provider in missing:                       # a lookup opens it with its driver alone; the state needs it
        found = [(WARNING, "connector-not-installed", (*path, "provider"), missing[provider])] if holds_state else []
        return found + _secret_problems(path, connection, _DATABASE_CREDENTIALS)
    found = [(ERROR, code, problem_path, message) for code, problem_path, message
             in check_field(connection, _connection_field(adapters), path)]
    if found:
        return found
    if adapter is not None:
        found.extend((WARNING if is_warning else ERROR, code, path, message)
                     for code, message, is_warning in adapter.validate(name, connection))
    return found + _secret_problems(path, connection, set(adapter.secret_keys) if adapter is not None else set())


def _secret_problems(path, connection, credentials):
    """Credentials as {{ secrets.NAME }} in the credential keys only, and none in `options` (sent in a URL)."""
    found, placed = [], "{{ secrets.* }} goes only in the connection's credential keys (%s)" % (
        ", ".join(sorted(credentials)) or "it has none")
    options = connection.get("options") if isinstance(connection.get("options"), dict) else {}
    for key, value in connection.items():
        if key == "options" and options:
            continue
        if key in credentials and value is not None and not (isinstance(value, str)
                                                             and _SECRET_REF.match(value.strip())):
            found.append((ERROR, "literal-secret", (*path, key), "must be a {{ secrets.NAME }} reference, not a "
                          "literal"))
        elif key not in credentials and any(text.startswith("secrets.") for text in _expressions(value)):
            found.append((ERROR, "secret-placement", (*path, key), placed))
    for key, value in options.items():
        if any(part in str(key).lower() for part in _CREDENTIAL_PARTS):
            found.append((ERROR, "secret-placement", (*path, "options", key), "a credential is no option: give it "
                          "in the connection's %s, as {{ secrets.NAME }}" % (" or ".join(sorted(credentials)) or
                                                                           "credential keys")))
        elif any(text.startswith("secrets.") for text in _expressions(value)):
            found.append((ERROR, "secret-placement", (*path, "options", key), placed))
    return found


def _lookup_problems(view, lookups):
    spec = view["spec"]
    found = [(ERROR, code, ("spec", *path), message) for code, path, message
             in (check_field(lookups, LOOKUPS_FIELD, ("lookups",)) if lookups is not None else [])]
    for section in ("config", "secrets"):
        for name, definition in (spec.get(section) or {}).items():
            if isinstance(definition, dict) and "lookup" in definition:
                found.extend((ERROR, code, ("spec", *path), message) for code, path, message in check_field(
                    definition["lookup"], INPUT_LOOKUP_FIELD, (section, name, "lookup")))
    if found:
        return found
    found.extend((ERROR, "bad-lookup", ("spec", *path), message) for path, message in check_lookups(view))
    found.extend((WARNING, "driver-not-installed", ("spec", *path), message)
                 for path, message in check_lookup_drivers(view))
    for name, lookup in (spec.get("lookups") or {}).items():
        if lookup.get("type") not in _SOURCE_LOOKUPS:
            found.append((ERROR, "bad-lookup", ("spec", "lookups", name, "type"), "lookup %r: a source's lookups "
                          "are of type %s (a listing of files is a job's)" % (name, ", ".join(_SOURCE_LOOKUPS))))
        elif lookup.get("type") == "database" and not isinstance(
                view["connections"].get(lookup.get("connection")), dict):
            found.append((ERROR, "unknown-connection", ("spec", "lookups", name, "connection"), "lookup %r: no "
                          "connection %r in `connections`" % (name, lookup.get("connection"))))
    return found


def _state_problems(view, state, adapters, missing):
    path = ("runtime", "state")
    if state is None:
        return []
    found = [(ERROR, code, problem_path, message) for code, problem_path, message
             in check_field(state, STATE_FIELD, path)]
    if found:
        return found
    if ("connection" in state) == ("sqlite" in state):
        return [(ERROR, "bad-value", path, "runtime.state needs either `sqlite` (a file) or `connection`")]
    name = view["name"]
    if isinstance(name, str) and re.match(NAME_PATTERN, name) and not re.match(JOB_NAME_PATTERN, name):
        found.append((ERROR, "bad-value", ("name",), "with runtime.state the source's name is its job name in the "
                      "state store: lowercase letters, digits and _, starting with a letter"))
    if "sqlite" in state and "schema" in state:
        found.append((ERROR, "unsupported-key", (*path, "schema"), "a SQLite state file has no schema (its tables "
                      "are prefixed)"))
    if len(state.get("scope") or "") > MAX_SCOPE_LENGTH:
        found.append((ERROR, "bad-value", (*path, "scope"), "scope must be at most %d characters"
                      % MAX_SCOPE_LENGTH))
    if "connection" in state:
        connection = view["connections"].get(state["connection"])
        provider = connection.get("provider") if isinstance(connection, dict) else None
        if connection is None:
            found.append((ERROR, "unknown-connection", (*path, "connection"), "no connection %r in `connections`"
                          % state["connection"]))
        elif provider not in missing and (provider in (_ENGINE_CATALOG, *_FILE_PROVIDERS) or not getattr(
                adapters.get(provider), "holds_state", False)):
            found.append((ERROR, "bad-value", (*path, "connection"), "connection %r (provider %s) cannot hold the "
                          "state: use `sqlite: FILE`, or a connection whose provider holds state" % (
                              state["connection"], provider)))
    return found


def _expressions(value):
    return [text for string in walk_strings(value) for text in references(string)]


def _places(view):
    """(path, value, the scopes its references may name) of every part that holds references."""
    places = [(("connections", name), connection, ("config", "secrets"))
              for name, connection in view["connections"].items()]
    for name, lookup in (view["spec"].get("lookups") or {}).items():
        if isinstance(lookup, dict):
            places.extend(((("spec", "lookups", name, key), value, ("config", "secrets", "row") if key == "transforms"
                            else ("config", "secrets")) for key, value in lookup.items()))
    state = view["runtime"].get("state")
    if isinstance(state, dict):
        places.extend(((("runtime", "state", key), value, ("config",)) for key, value in state.items()))
    return places


def _reference_problems(view):
    declared = {section: set(view["spec"].get(section) or ()) for section in ("config", "secrets")}
    found = []
    for path, value, scopes in _places(view):
        for text in _expressions(value):
            match = INPUT_REF.match(text)
            scope = match.group(1) if match else text.split(".", 1)[0]
            if scope not in scopes or (scope == "row" and "." not in text) or (match is None and scope != "row"):
                found.append((ERROR, "unknown-reference", path, "{{ %s }}: here a reference is {{ %s }}" % (
                    text, " }}, {{ ".join("%s.%s" % (s, "COLUMN" if s == "row" else "NAME") for s in scopes))))
            elif match and match.group(2) not in declared[scope]:
                found.append((ERROR, "unknown-reference", path, "{{ %s }}: %r is not declared in spec.%s" % (
                    text, match.group(2), scope)))
    return found


def job_part_inputs(source):
    """The (section, name) of the inputs that the source's connections, lookups and runtime.state read."""
    found = set()
    for _, value, _ in _places(job_view(source)):
        for text in _expressions(value):
            match = INPUT_REF.match(text)
            if match:
                found.add((match.group(1), match.group(2)))
    return found


def extend_schema(schema):
    """A source's JSON schema with its job parts: `connections`, spec.lookups, an input's `lookup:`, runtime.state."""
    adapters, _ = load_adapters([provider for provider in SQL_PROVIDERS if provider not in _FILE_PROVIDERS])
    definitions, properties = schema["definitions"], schema["properties"]
    definitions.update({"connection": json_schema_of(_connection_field(adapters)),
                        "lookups": json_schema_of(LOOKUPS_FIELD), "input_lookup": json_schema_of(INPUT_LOOKUP_FIELD),
                        "state": json_schema_of(STATE_FIELD), "source_runtime": copy.deepcopy(definitions["runtime"])})
    definitions["input"]["properties"]["lookup"] = {"$ref": "#/definitions/input_lookup"}
    definitions["source_runtime"]["properties"]["state"] = {"$ref": "#/definitions/state"}
    properties["spec"]["properties"]["lookups"] = {"$ref": "#/definitions/lookups"}
    properties["runtime"] = {"$ref": "#/definitions/source_runtime"}
    properties["connections"] = {
        "type": "object", "propertyNames": {"type": "string", "pattern": NAME_PATTERN},
        "additionalProperties": {"$ref": "#/definitions/connection"},
        "description": "The databases its lookups query (type database) and its runtime.state lives in."}
    return schema
