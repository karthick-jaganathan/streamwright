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
A state store on a connection as a job declares one (a provider whose connector holds state, and its keys), opened by
its connector's own state support outside a job's DuckDB session: a service's state, a run's history.
"""

import os

from streamwright.core.jobs.duckdb.adapter import AdapterError
from streamwright.core.jobs.duckdb.loading import load_adapters
from streamwright.core.jobs.state import open_sqlite, open_store
from streamwright.core.jobs.state.dialects import DEFAULT_SCHEMA
from streamwright.core.jobs.state.target import describe_connection
from streamwright.core.runtime.templates import render

__all__ = ["open_connection_state", "open_job_state", "open_run_store"]

_EPHEMERAL_STATE = "__streamwright_state"


def open_connection_state(name, connection, schema=None, *, where=None):
    """
    The state store of connection `name` (rendered: its secrets filled in) and `schema`; raises ValueError when it
    cannot be opened, the reason after `where` (default: the name).
    """
    where, provider = where or name, connection["provider"]
    adapters, missing = load_adapters([provider])
    if provider in missing:
        raise ValueError("%s: %s" % (where, missing[provider]))
    adapter = adapters[provider]
    try:
        if provider == "duckdb" or not adapter.holds_state:   # a DuckDB catalog lives in a job's own session
            raise ValueError("%s: provider %s cannot hold a state store (use a provider whose connector holds state, "
                             "or state.url)" % (where, provider))
        problems = [message for _, message, warning in adapter.validate(name, connection) if not warning]
        if problems:
            raise ValueError("%s: %s" % (where, "; ".join(problems)))
        schema = schema or DEFAULT_SCHEMA
        store = adapter.open_state(None, name, connection, schema)
    except AdapterError as exc:
        raise ValueError("%s: %s" % (where, exc)) from None
    store.target = describe_connection(name, provider, connection, schema)
    return store


def open_job_state(job, session, adapters, base_dir):
    """The job's StateStore: runtime.state.sqlite, runtime.state.connection, or an in-memory store."""
    state = (job.get("runtime") or {}).get("state") or {}
    if state.get("sqlite"):
        path = state["sqlite"]
        return open_sqlite(path if os.path.isabs(path) or base_dir is None else os.path.join(base_dir, path))
    if state.get("connection"):
        name = state["connection"]
        connection = job["connections"][name]
        schema = state.get("schema", DEFAULT_SCHEMA)
        store = adapters[connection["provider"]].open_state(session, name, connection, schema)
        store.target = describe_connection(name, connection["provider"], connection, schema)
        return store
    session.attach(_EPHEMERAL_STATE, ":memory:")
    return open_store(session.connection_factory(), "duckdb", DEFAULT_SCHEMA, catalog=_EPHEMERAL_STATE,
                      target="duckdb in memory (no runtime.state)")


def open_run_store(raw, values, base_dir):
    """
    The job's state store for the run itself (the leases it takes at a level, its history), opened apart from its
    passes with `values` ({config, secrets}: the run's inputs): None when the store is in memory or in a DuckDB
    database (a pass's session attaches it).
    """
    state = (raw.get("runtime") or {}).get("state") or {}
    if state.get("sqlite"):
        path = str(render(state["sqlite"], {"config": values["config"]}))
        if path == ":memory:":
            return None
        return open_sqlite(path if os.path.isabs(path) or base_dir is None else os.path.join(base_dir, path))
    connection = (raw.get("connections") or {}).get(state.get("connection") or "")
    if not isinstance(connection, dict) or connection.get("provider") == "duckdb":
        return None
    return open_connection_state(state["connection"], render(dict(connection), values), state.get("schema"))
