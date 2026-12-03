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
A run's row in its job's run history (sw_runs), written when the run ends: also a run that failed before it had a batch
(a lookup, a database it cannot reach, a job that is not valid), which no batch would show, so `state runs` and the
console do. The state store
is opened from runtime.state with the run's own config and secrets (STREAMWRIGHT_SECRET_*, --secrets; no lookup runs
again): a store whose credentials come from lookups, an in-memory one, or one that cannot be reached records nothing,
and says why in the log.
"""

import contextlib
import dataclasses
import logging
import os
import re
from typing import Any

from streamwright.core.jobs.check.rules import JOB_NAME_PATTERN
from streamwright.core.jobs.duckdb.state_connections import open_connection_state
from streamwright.core.jobs.inputs import InputError, effective_config, secret_values
from streamwright.core.jobs.lookups.passes import walk_passes
from streamwright.core.jobs.run_logs import exit_code_of
from streamwright.core.jobs.run_names import owner_id
from streamwright.core.jobs.state.url import StateDatabaseMissingError, open_url
from streamwright.core.jobs.types import BUSY_EXIT
from streamwright.core.runtime.logs import fields
from streamwright.core.runtime.logs.lines import utc_now
from streamwright.core.runtime.templates import render

__all__ = ["recorded_run"]

LOG = logging.getLogger("streamwright.duckdb")


@dataclasses.dataclass
class _Run:
    started_at: Any
    result: Any = None
    error: BaseException | None = None
    recorded: bool = True
    owner: str | None = None
    store: Any = None                   # the run's own state store, when it opened one (lease_levels)


@contextlib.contextmanager
def recorded_run(raw, run_id, *, inputs, redact, invalid=(), enabled=True, owner=None, run_log=None):
    """
    Records the run when it ends (unless not `enabled`: a dry run): set `.result` on what it yields. A run that raised
    is recorded as failed with its error; one of `invalid` (a job that is not valid: nothing ran) only in a store that
    exists already, without a word when there is none. `inputs`: (config, secrets, environ, base_dir) as the run was
    given them; `owner`: the run's lease owner (run_names.run_owner). `run_log` (jobs.run_logs.RunLog): closed after
    the run's history with the run's exit code, and recorded in the same store.
    """
    run = _Run(utc_now(), recorded=enabled, owner=owner)
    try:
        yield run
    except BaseException as exc:
        run.error = exc
        raise
    finally:
        store = _record(raw, run_id, run, inputs, redact, invalid=invalid) if run.recorded else None
        if run_log is not None:
            run_log.close(store, exit_code_of(run.error) if run.error is not None
                          else run.result.exit_code if run.result is not None else None)


def _outcome(run, redact):
    found = {"started_at": run.started_at, "finished_at": utc_now(), "owner_id": run.owner or owner_id()}
    result = run.result
    if run.error is not None or result is None:
        error = "interrupted" if not isinstance(run.error, Exception) else "%s: %s" % (type(run.error).__name__,
                                                                                         run.error)
        return {**found, "status": "failed", "unbatched_failures": 1, "error": redact(error)}
    walked = list(walk_passes(result.fan_out, result.passes)) if result.fan_out else []
    passes = [entry for _, entry in walked if "passes" not in entry]
    failures = [{"item": " ".join("%s=%s" % step for step in path), "status": entry["status"],
                 "job_ids": list(entry.get("job_ids") or ()), "error": entry.get("error")}
                for path, entry in walked if entry["status"] in ("failed", "busy") and _own_failure(entry)]
    status = "busy" if result.exit_code == BUSY_EXIT else "failed" if result.exit_code else \
        "skipped" if result.lock_skipped else "succeeded"
    error = redact(result.error) if result.exit_code and result.error else None
    return {**found, "status": status, "batches": len(result.batches), "error": error, "failures": failures,
            # a failure no batch holds: a pass without job ids (it never got to its runner: a lookup, the store), or
            # an outer item whose items could not be listed
            "unbatched_failures": sum(1 for failure in failures if failure["status"] == "failed"
                                      and not failure["job_ids"]),
            "passes": len(passes) if result.fan_out else None,
            "failed_passes": sum(1 for entry in passes if entry["status"] in ("failed", "not_run"))
            if result.fan_out else None}


def _own_failure(entry):
    """A pass that failed, or an outer item that failed before any of its items ran (its items' lookup)."""
    return "passes" not in entry or not entry["passes"]


def _record(raw, run_id, run, inputs, redact, *, invalid=()):
    """Records the run in its store; the store (None when it has none, or could not be opened)."""
    runtime, name = raw.get("runtime"), raw.get("name")
    state = runtime.get("state") if isinstance(runtime, dict) else None     # a job that is not valid: as written
    if not isinstance(state, dict) or not (state.get("sqlite") or state.get("connection")):
        return None                                # an in-memory store keeps no history
    if not isinstance(name, str) or not re.match(JOB_NAME_PATTERN, name):
        return None                                # a name no history can hold (its validation says so)
    store = None
    try:
        store = run.store or _store(raw, state, inputs)
        store.record_run(name, run_id, _outcome(run, redact))
    except StateDatabaseMissingError as exc:
        if not isinstance(run.error, invalid):     # a job that is not valid and never ran: no history to add to
            _not_recorded(redact, exc)
    except Exception as exc:  # the store's own error, or credentials only lookups give: the run's log has it all
        _not_recorded(redact, exc)
    return store


def _not_recorded(redact, exc):
    LOG.warning("the run is not in the job's run history: %s", redact(str(exc).strip().split("\n", 1)[0]),
                extra=fields(event="run_not_recorded"))


def _store(raw, state, inputs):
    config, secrets, environ, base_dir = inputs
    try:
        values = effective_config(raw, config)
    except (InputError, ValueError):               # an input only a lookup gives: the run's own values
        values = dict(config or {})
    if state.get("sqlite"):
        path = str(render(state["sqlite"], {"config": values}))
        path = path if os.path.isabs(path) or base_dir is None else os.path.join(base_dir, path)
        return open_url("sqlite:///" + os.path.abspath(path), existing=True)
    try:
        secret_map = secret_values(raw, secrets, environ)
    except (InputError, ValueError):               # a secret only a lookup gives: those the run was given
        secret_map = {}
    name = state["connection"]
    connection = render(dict(raw["connections"][name]), {"config": values, "secrets": secret_map})
    return open_connection_state(name, connection, state.get("schema"))
