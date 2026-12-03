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
The state databases of a service, from a `state` block (serve.yaml's run queue, a console client's store): a state
database URL, or a connection as a job declares one, its {{ secrets.NAME }} filled in (STREAMWRIGHT_SECRET_<NAME>, or
values already looked up). Opening one: streamwright.core.http_service.state_store.
"""

import os
import re
import urllib.parse
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from streamwright.core.config.inputs import SECRET_ENV_PREFIX, secrets_from_env
from streamwright.core.jobs.fields import Field

__all__ = ["DEFAULT_QUEUE_FILE", "STATE_CONNECTION_FIELD", "STATE_HINTS", "STATE_SCHEMA_FIELD", "StateSpec",
           "state_spec"]

STATE_CONNECTION_FIELD = Field("object", description="a connection as a job declares one (a provider whose connector "
                                                     "holds state, and its keys); {{ secrets.NAME }} for credentials")
STATE_SCHEMA_FIELD = Field("string", description="with connection: the schema of the tables (default streamwright)")
STATE_HINTS = MappingProxyType({
    "sqlite": "a SQLite database is a url here: `url: sqlite:///PATH` (a relative PATH starts at this file's folder); "
              "`sqlite: PATH` is a job's runtime.state key"})
DEFAULT_QUEUE_FILE = "queue.db"
_SECRET = re.compile(r"\{\{\s*secrets\.([A-Za-z_][A-Za-z0-9_]*)\s*\}\}")
_REFERENCE = re.compile(r"\{\{.*?\}\}", re.S)


@dataclass(frozen=True)
class StateSpec:
    """A state database: a URL, or a connection (provider and keys) and its schema; secrets rendered."""
    url: str | None = None
    connection: Any = None
    schema: str | None = None


def _secrets(value, where, environ, problems, *, in_url=False, known=None, enrol=None):
    """
    `value` with each {{ secrets.NAME }} replaced by STREAMWRIGHT_SECRET_<NAME> (percent-encoded in a URL), or by
    `known[NAME]` (values already resolved, e.g. by lookups) first; `enrol(text)` learns each value put in (and its
    percent-encoded form), for a redactor.
    """
    if isinstance(value, dict):
        return {key: _secrets(item, "%s.%s" % (where, key), environ, problems, known=known, enrol=enrol)
                for key, item in value.items()}
    if not isinstance(value, str) or "{{" not in value:
        return value
    problems.extend("%s: %s: only {{ secrets.NAME }} references are allowed here" % (where, reference)
                    for reference in _REFERENCE.findall(value) if not _SECRET.fullmatch(reference))
    found = {**secrets_from_env(_SECRET.findall(value), environ), **(known or {})}

    def secret(match):
        if match.group(1) not in found:
            problems.append("%s: the secret %s is not set (%s%s)" % (where, match.group(1), SECRET_ENV_PREFIX,
                                                                     match.group(1).upper()))
            return ""
        text, quoted = found[match.group(1)], urllib.parse.quote(found[match.group(1)], safe="")
        if enrol is not None:
            for form in {text, quoted}:
                enrol(form)
        return quoted if in_url else text

    return _SECRET.sub(secret, value)


def _beside(url, folder):
    """A sqlite:/// URL with a relative path, made relative to serve.yaml's folder."""
    scheme, separator, rest = url.partition(":///")
    if scheme != "sqlite" or not separator or rest.startswith("/") or rest.split("?")[0] in ("", ":memory:"):
        return url
    return "%s:///%s" % (scheme, os.path.join(folder, rest))


def _default_queue(folder, environ):
    """
    The queue of a service without `state`: queue.db in systemd's StateDirectory when the service runs under one
    (its units' writable folder: serve.yaml's folder is read-only there), else beside serve.yaml.
    """
    state_directory = (environ.get("STATE_DIRECTORY") or "").split(":")[0]
    return "sqlite:///" + os.path.join(state_directory or folder, DEFAULT_QUEUE_FILE)


def state_spec(state, folder, environ, problems, env_problems=None, *, known=None, queue=True, enrol=None):
    """
    The StateSpec of a `state` block (serve.yaml's, a console client's store); a missing secret is one of
    `env_problems` (default: `problems`); `known`: secret values already resolved; `queue`: it holds serve's run queue
    (not a DuckDB file, which one process at a time may write); `enrol(text)` learns each secret value put in.
    """
    env_problems = problems if env_problems is None else env_problems
    if not state:                                 # local use (checked by the caller)
        return StateSpec(url=_default_queue(folder, environ))
    if ("url" in state) == ("connection" in state):
        problems.append("state: give exactly one of url or connection")
        return StateSpec(url="")
    if "url" in state:
        if "schema" in state:
            problems.append("state.schema: goes with state.connection; a URL names its schema (?schema=NAME)")
        if queue and str(state["url"]).startswith("duckdb:"):
            problems.append("state.url: a DuckDB file cannot hold the run queue: serve and its workers are separate "
                            "processes, and DuckDB lets one process write a file (sqlite:///queue.db locally, or a "
                            "network database)")
        return StateSpec(url=_beside(_secrets(state["url"], "state.url", environ, env_problems, in_url=True,
                                              known=known, enrol=enrol), folder))
    connection = _secrets(dict(state["connection"]), "state.connection", environ, env_problems, known=known,
                          enrol=enrol)
    if not connection.get("provider"):
        problems.append("state.connection.provider: required (a provider whose connector holds state)")
    return StateSpec(connection=MappingProxyType(connection), schema=state.get("schema"))
