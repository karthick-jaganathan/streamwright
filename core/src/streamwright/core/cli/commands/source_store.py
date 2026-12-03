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
The state store of a source's runs (source.yaml's runtime.state), kept as a DuckDB job keeps its own: the runs'
bookmarks, their history (sw_runs: `streamwright state runs`, the console) and a lease, under the source's name.

A run takes its scope's lease (one run per source and scope: another is busy, exit 75), abandons the unfinished
batches of runs that stopped, and starts from the bookmarks of the scope's last completed batch (`carry.bookmarks`).
Its batch is recorded when it starts and completed with its bookmarks and a receipt per export once its output is
closed; a run that fails leaves its batch failed (the next run abandons it). Without runtime.state, with sqlite
":memory:" or a SQLite file that is not there (unless migrations are applied: they create it), the run keeps its
bookmarks as it always did: no store.
"""

import copy
import logging
import os

from streamwright.core.config.job_view import has_store, job_view
from streamwright.core.jobs.duckdb.state_connections import open_connection_state
from streamwright.core.jobs.locking import applies_migrations, check_key, scope_token
from streamwright.core.jobs.run_leases import RunLeases
from streamwright.core.jobs.run_logs import opened
from streamwright.core.jobs.run_names import batch_id, run_owner
from streamwright.core.jobs.state import StateError, open_sqlite
from streamwright.core.jobs.types import ERROR_TEXT_LIMIT, WriteReceipt
from streamwright.core.runtime.logs.lines import utc_now
from streamwright.core.runtime.templates import render

__all__ = ["LEASE_SECONDS", "SourceStore", "StoreError", "open_source_store"]

LOG = logging.getLogger("streamwright.source")
LEASE_SECONDS = 300                       # renewed every third of it while the run goes (RunLeases' heartbeat)
_CARRY = "bookmarks"


class StoreError(Exception):
    """The state store cannot be opened or prepared (its database, credentials or migrations): the run fails."""


def open_source_store(source, config, secrets, *, base_dir, run_id, migrate=False, redact=str, unstarted=False,
                      run_log=None, started_at=None):
    """
    The SourceStore of a run with these inputs, or None (the run keeps its bookmarks without one). `migrate`
    (--apply-state-migrations) or runtime.state.apply_migrations: create or upgrade the state tables. `unstarted`: for
    the history of a run that stopped before it started, only a store that exists (nothing is created, a missing file
    is not reported). `run_log`: the run's own log file (jobs.run_logs.RunLog), recorded in the store; `started_at`:
    when the run started (default: now). Raises StoreError.
    """
    if not has_store(source):
        return None
    view = job_view(source)
    apply = applies_migrations(view, migrate) and not unstarted
    try:
        state = render(view["runtime"]["state"], {"config": config})
        if state.get("sqlite") is not None:
            path = os.path.expanduser(str(state["sqlite"]))
            if path == ":memory:":
                return None
            path = path if os.path.isabs(path) else os.path.join(base_dir, path)
            if not os.path.exists(path) and not apply:
                if not unstarted:
                    LOG.warning("the state database %s is not there: the run keeps its bookmarks as without "
                                "runtime.state (--state FILE); `streamwright state migrate --url sqlite:///%s` or "
                                "--apply-state-migrations creates it", path, path)
                return None
            store = open_sqlite(path)
        else:
            name = state["connection"]
            connection = render(dict(view["connections"][name]), {"config": config, "secrets": secrets})
            store = open_connection_state(name, connection, state.get("schema"), where="runtime.state")
        store.prepare(migrate=apply)
        scope = str(state.get("scope") or "")
        check_key("runtime.state.scope", scope_token(scope))
        _not_a_jobs(store, view["name"])
    except Exception as exc:     # the database's own error (refused, a bad password), a pending migration, a bad scope
        raise StoreError("runtime.state: %s" % redact(str(exc).strip().split("\n", 1)[0])) from None
    opened(run_log, store)                    # where the run's log file is, while it is written
    return SourceStore(store, view["name"], scope, run_id, redact=redact, run_log=run_log, started_at=started_at)


def _not_a_jobs(store, name):
    """StateError when the store's batches of `name` are a job's: a source and a job of one name would share them."""
    latest = store.list_batches(name, limit=1)
    found = (latest[0].get("engine_metadata") or {}) if latest else {}
    if found and found.get("engine") != "source":
        raise StateError("%s holds the batches of a job named %s: a source and a job need their own names (or "
                         "stores)" % (getattr(store, "target", None) or "the state store", name))


def _overlaid(stored, given):
    """The store's bookmarks with those of a --state file laid over them, stream by stream (None: neither)."""
    if given is None:
        return stored
    start = copy.deepcopy(stored) if stored else {}
    for key, value in given.items():
        if key == "bookmarks" and isinstance(value, dict):
            start.setdefault("bookmarks", {}).update(copy.deepcopy(value))
        else:
            start[key] = copy.deepcopy(value)
    return start


class SourceStore:
    """One run's use of the store: begin() takes the lease, commit() saves its bookmarks, end() records the run."""

    def __init__(self, store, name, scope, run_id, *, redact=str, lease_seconds=LEASE_SECONDS, run_log=None,
                 started_at=None):
        self.store, self.name, self.scope, self.run_id, self.redact = store, name, scope, run_id, redact
        self.run_log = run_log
        self.target = getattr(store, "target", None) or "the state store"
        self.started_at = started_at or utc_now()
        self.lease, self.batch, self.manifest, self.committed = None, None, None, False
        self.leases = RunLeases(run_owner(run_id), every=max(1, lease_seconds // 3), redact=redact)
        self.lease_seconds = lease_seconds

    def begin(self, given=None):
        """
        Takes the lease (LeaseHeldError: another run of the scope holds it) and records the run's batch; the state the
        run starts from: the scope's last completed bookmarks with those of `given` (--state FILE) laid over them,
        stream by stream (None: there are none).
        """
        self.lease = self.leases.take(self.store, self.name, (scope_token(self.scope),), seconds=self.lease_seconds,
                                      scope=self.scope)
        for batch in self.store.list_incomplete_batches(self.name, self.scope):
            self._settle(batch)
        last = self.store.find_latest_completed_batch(self.name, self.scope)
        found = (last["manifest"].get("carry") or {}).get(_CARRY) if last else None
        start = _overlaid(found, given)
        sequence = self.store.next_batch_sequence(self.lease, self.scope)
        self.batch = batch_id(self.name, self.scope, sequence)
        self.manifest = {"batch_ts": self.started_at.strftime("%Y-%m-%dT%H:%M:%S.%fZ"), "run_id": self.run_id,
                         "pinned": {}, "messages": [], "carry": {_CARRY: start or {}}}
        self.store.record_batch(self.lease, self.batch, "received", self.manifest, batch_sequence=sequence,
                                scope=self.scope, engine_metadata={"engine": "source", "request_id": self.run_id})
        self.store.record_batch(self.lease, self.batch, "processing", self.manifest)
        origin = " over ".join(([] if given is None else ["--state"]) + ([] if found is None else [
            "the bookmarks of %s" % last["batch_id"]]))
        LOG.info("state: %s%s, run %s: %s", self.target, ", scope %s" % self.scope if self.scope else "", self.run_id,
                 "it starts from %s" % origin if origin else "no bookmarks yet")
        return start

    def _settle(self, batch):
        """A batch of a run that stopped: completed when its output was closed (committed), else abandoned."""
        name, status = batch["batch_id"], batch["status"]
        if status in ("committed", "acked"):
            for step in ("acked", "completed")[1 if status == "acked" else 0:]:
                self.store.record_batch(self.lease, name, step, batch["manifest"])
            LOG.warning("state: completed batch %s: its run stopped after its output was written", name)
            return
        self.store.record_batch(self.lease, name, "abandoned", batch["manifest"],
                                error=batch.get("error") or "its run stopped before it finished")
        LOG.warning("state: abandoned batch %s (%s): its run did not finish", name, status)

    def fence(self):
        """Raises StaleLeaseError once another run took the lease over (before the output is closed)."""
        self.leases.check(self.lease)
        self.store.check_lease(self.lease)

    def commit(self, state, outputs):
        """The run's output is closed: its bookmarks (`state`) and a receipt per export are saved."""
        self.manifest["carry"] = {_CARRY: state or {}}
        for entry in outputs:
            where = entry.get("path") or entry.get("table") or entry.get("state") or "stdout"
            self.store.record_receipt(self.lease, self.batch, WriteReceipt(
                entry["export"], str(where), entry.get("records"), files=(entry["path"],) if entry.get("path")
                else ()), self.manifest)
        self.store.commit_batch(self.lease, self.batch, self.manifest, {})
        self.committed = True                # its bookmarks are kept: should the run stop now, the next completes it
        LOG.info("state: the bookmarks are saved (%s)", self.batch)
        try:
            for status in ("acked", "completed"):
                self.store.record_batch(self.lease, self.batch, status, self.manifest)
        except Exception as exc:
            LOG.warning("state: batch %s stays committed, the next run completes it: %s", self.batch,
                        self.redact(str(exc).strip().split("\n", 1)[0]))

    def end(self, status, error=None):
        """
        The run ended (succeeded, failed, busy): its batch failed unless committed, its history row, the lease; then
        its log file, whose last lines its command writes, is recorded here (jobs.run_logs.RunLog.close).
        """
        error = self.redact(error)[:ERROR_TEXT_LIMIT] if error else None
        try:
            if self.batch is not None and not self.committed:     # fenced: not once the run lost its lease
                self._quietly("its batch is not marked failed", self.store.record_batch, self.lease, self.batch,
                              "failed", self.manifest, error=error or status)
            self._quietly("the run is not recorded", self.store.record_run, self.name, self.run_id, {
                "started_at": self.started_at, "finished_at": utc_now(), "status": status, "error": error,
                "owner_id": self.leases.owner, "batches": 1 if self.batch is not None else 0,
                "unbatched_failures": 1 if status == "failed" and self.batch is None else 0})
        finally:
            if self.lease is not None:
                self.leases.release(self.lease)
            self.leases.close()
            if self.run_log is not None:
                self.run_log.close(self.store)

    def _quietly(self, what, action, *args, **kwargs):
        """The store's own failure must not hide the run's outcome: it is logged."""
        try:
            action(*args, **kwargs)
        except Exception as exc:
            LOG.warning("state: %s in %s: %s", what, self.target, self.redact(str(exc).strip().split("\n", 1)[0]))
