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
runtime.state.lease taken at its level. A lease that reads only the run's inputs (or a job without runtime.fan_out)
is taken by the run before its items are listed and held until the run ends; one that reads an outer fan_out level's
item (an account, while each feed is a pass) is taken when that item starts and released when its passes are done. The
run holds it (run_leases) and its passes under it take it again as theirs; a lease of the innermost item is each
pass's own (the runner takes it). Held by another run, the item (or the run) is busy: `wait` waits up to the lock's
timeout first; `fail` and `wait` start nothing more at its level and above (the run exits BUSY_EXIT), `prune` skips it
and goes on. Before letting the lease go, the run resumes the unfinished jobs under it that none of its passes
touched (a feed that left the listing): a resume-only pass per scope, with its jobs' pinned config and the secrets of
the lease's level. A scope whose unfinished jobs all failed is given up under failed_job_policy abandon, as a pass of
its scope would, without a pass: the job may have changed since they pinned their inputs.
"""

import collections
import contextlib
import logging

from streamwright.core.jobs.locking import parse_lock_timeout, resolve_failed_job_policy, scope_token
from streamwright.core.jobs.lookups.levels import references
from streamwright.core.jobs.lookups.passes import ItemBusyError, pass_batches
from streamwright.core.jobs.refs import resolve
from streamwright.core.jobs.state import LeaseHeldError
from streamwright.core.jobs.types import BUSY_EXIT
from streamwright.core.runtime.logs import fields

__all__ = ["LeaseLevels", "Resumed", "lease_level", "store_inputs"]

LOG = logging.getLogger("streamwright.lookups")
Resumed = collections.namedtuple("Resumed", "scope code result error")      # a resume-only pass and how it ended


def _lease(job):
    lease = ((job.get("runtime") or {}).get("state") or {}).get("lease")
    return lease if isinstance(lease, str) and lease.strip() else None


def _names(text):
    return sorted({path.split(".")[0] for namespace, path in references(text) if namespace == "config"})


def store_inputs(lookups, node):
    """{config, secrets}: the run's values of the inputs `node` reads (where the state store is), lookups' too."""
    named = {(section, path.split(".")[0]) for section, path in references(node)}
    return {section: lookups.input_values(section, sorted(name for found, name in named if found == section))
            for section in ("config", "secrets")}


def lease_level(job, lookups):
    """
    Where runtime.state.lease is taken: 0 by the run; N for each item of fan_out level N (1 the outermost); None by
    each pass (no lease, or one of the innermost item).
    """
    lease = _lease(job)
    if lease is None:
        return None
    level = max((lookups.input_level("config", name) for name in _names(lease)), default=0)
    return level if not lookups.levels or level < len(lookups.levels) else None


class LeaseLevels:
    """
    The lease a run takes at its level (the items' hook of lookups.passes.run_passes). `open_store()`: the run's own
    state store, None when there is none (in memory, or a DuckDB database its passes attach: each pass then takes the
    lease itself); `resume(config, secrets)`: a resume-only pass, (exit code, result, error); `batches(outcomes)`: the
    batches passes processed (default: their results' `batches`). `policy` and `timeout` (the --state-lock-* options)
    override runtime.state.lock's, `failed_job_policy` (--failed-job-policy) runtime.state.failed_job_policy.
    """

    def __init__(self, job, lookups, leases, open_store, *, resume=None, batches=pass_batches, policy=None,
                 timeout=None, failed_job_policy=None):
        self.job, self.lookups, self.leases, self.resume, self.batches = job, lookups, leases, resume, batches
        state = (job.get("runtime") or {}).get("state") or {}
        lock = state.get("lock") if isinstance(state.get("lock"), dict) else {}
        self.policy = policy or lock.get("policy") or "fail"
        self.timeout = parse_lock_timeout(timeout if timeout is not None else lock.get("timeout"))
        self.abandons = resolve_failed_job_policy(job, failed_job_policy).policy == "abandon"
        self.seconds = int(state.get("ttl_seconds") or 300)
        self.level = lease_level(job, lookups)
        self.store = open_store() if self.level is not None else None
        self.level = self.level if self.store is not None else None
        self.resumed = []                        # Resumed: the resume-only passes

    def name(self, chain):
        """The lease rendered for the item that ends `chain` (() the run)."""
        text = _lease(self.job)
        return str(resolve({"lease": text}, self.lookups.input_values("config", _names(text), chain))[0]["lease"])

    @contextlib.contextmanager
    def hold(self, chain, outcomes):
        """
        The lease of the item that ends `chain` (() the run) while it runs, when it is taken at that item's level:
        ItemBusyError when another run holds it. `outcomes`: its passes' (filled by the time it ends; the batches they
        processed are not resumed again).
        """
        if self.level is None or len(chain) != self.level:
            yield
            return
        name = self.name(chain)
        try:
            lease = self.leases.take(self.store, self.job["name"], (scope_token(name),), seconds=self.seconds,
                                     policy="wait" if self.policy == "wait" else "fail", timeout=self.timeout)
        except LeaseHeldError as exc:
            raise ItemBusyError(str(exc)) from None
        try:
            yield
            self._resume_orphans(name, chain, set(self.batches(outcomes)), lease)
        finally:
            self.leases.release(lease)

    def _resume_orphans(self, name, chain, done, lease):
        """
        The unfinished jobs under lease `name` of the scopes no pass of the run worked on: a scope's failed jobs are
        given up under failed_job_policy abandon (no pass: its pinned inputs may no longer fit the job), any other
        scope's are resumed by a pass.
        """
        scopes, ran = collections.defaultdict(list), self.leases.ran(self.job["name"])
        for batch in self.store.list_incomplete_batches(self.job["name"], lease=name):
            if batch["batch_id"] not in done and batch["scope"] not in ran:
                scopes[batch["scope"]].append(batch)
        for scope, batches in sorted(scopes.items()):
            if self.abandons and all(batch["status"] == "failed" for batch in batches):
                for batch in batches:
                    self.store.record_batch(lease, batch["batch_id"], "abandoned", batch["manifest"],
                                            error=batch.get("error"))
                    LOG.warning("lease %s: job %s of scope %s abandoned: it failed, and no item of this run has its "
                                "scope (failed_job_policy abandon); its error: %s", name, batch["batch_id"], scope,
                                batch.get("error") or "no detail",
                                extra=fields(event="orphan_abandoned", job_id=batch["batch_id"]))
                continue
            batch = batches[0]
            config = ((batch.get("manifest") or {}).get("inputs") or {}).get("config")
            if self.resume is None or not isinstance(config, dict):
                LOG.warning("lease %s: job %s of scope %s is unfinished and has no pinned inputs to resume it from",
                            name, batch["batch_id"], scope, extra=fields(event="orphan_left"))
                continue
            LOG.info("lease %s: resuming the unfinished jobs of scope %s (no item of this run has it)", name, scope,
                     extra=fields(event="orphan_resume"))
            try:
                code, result, error = self.resume(dict(config), self.lookups.inputs(chain, partial=True)[1])
            except Exception as exc:  # its inputs no longer resolve, say: the run fails (`state abandon` gives up)
                code, result, error = 1, None, self.lookups.redact("%s: %s" % (type(exc).__name__, exc))
                LOG.warning("lease %s: the jobs of scope %s were not resumed: %s", name, scope, error,
                            extra=fields(event="orphan_failed"))
            if code:
                error = "%s; job(s) %s" % (error or "exit %d" % code, ", ".join(found["batch_id"] for found in batches))
            self.resumed.append(Resumed(scope, code, result, error))

    def merged_exit(self, code, error=None):
        """
        (exit code, error) of a run whose own were `code` and `error`, with its resume-only passes': a failure (1)
        outranks busy (BUSY_EXIT), which outranks 0.
        """
        failed = [found for found in self.resumed if found.code]
        if not failed:
            return code, error
        theirs = BUSY_EXIT if all(found.code == BUSY_EXIT for found in failed) else 1
        rank = {0: 0, BUSY_EXIT: 1}
        text = ("the unfinished jobs of %d scope(s) under the lease did not complete: %s; `streamwright state abandon "
                "--url URL JOB_ID` gives up a job that can no longer run" % (len(failed), "; ".join(
                    "%s (%s)" % (found.scope, found.error or "exit %d" % found.code) for found in failed)))
        return (theirs if rank.get(theirs, 2) > rank.get(code, 2) else code), "; ".join(filter(None, (error, text)))
