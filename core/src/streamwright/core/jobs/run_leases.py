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
A run's leases. The run holds them, one owner for all its passes (run_names.run_owner): a token is taken once and
shared by the passes that need it, and released (its row deleted) when the last of them is done with it. One heartbeat
renews every row of the run from its first take until the run ends, uploads included; a row found taken over, or not
renewed for a whole ttl, fences the passes that hold it (StaleLeaseError at their next write). Two passes of one run
never work on one scope at once.
"""

import collections
import itertools
import threading
import time

from streamwright.core.jobs.run_names import log_event, owner_id
from streamwright.core.jobs.state import LeaseHeldError, StaleLeaseError
from streamwright.core.jobs.types import Lease
from streamwright.core.runtime.logs.context import bind

__all__ = ["RunLeases"]


class _Held:
    """A token the run holds: its epoch, its uses ({take: the store it went through}), when it was last renewed."""

    def __init__(self, generation, epoch, renewed):
        self.generation, self.epoch, self.renewed, self.uses = generation, epoch, renewed, {}


class _Use:
    """One take of the run, until it is released: its lease, store and scope reservation."""
    __slots__ = ("claim", "lease", "scope", "store")

    def __init__(self, lease, store, scope, claim):
        self.lease, self.store, self.scope, self.claim = lease, store, scope, claim


class RunLeases:
    """The leases of one run, shared by its passes. Thread-safe; made in the run's log context (its heartbeat's)."""

    RETRY_SECONDS = 0.2

    def __init__(self, owner=None, *, every=None, log=None, redact=None, clock=time.monotonic):
        """`every`: seconds between renewals (default: a third of the longest ttl taken, at least 1)."""
        self.owner = owner or owner_id()
        self.every, self._log, self._redact, self._clock = every, log or log_event, redact or str, clock
        self._lock = threading.Lock()
        self._stop, self._thread, self._beat = threading.Event(), None, bind(self._beats)
        self._reset()

    def _reset(self):
        self._held = {}                              # (job, token) -> _Held
        self._uses = {}                              # id(lease) -> _Use (it keeps the lease: ids stay unique)
        self._taking = collections.Counter()         # (job, token) -> takes under way
        self._scopes = {}                            # (job, scope) -> the claim of the take working on it
        self._ran = set()                            # (job, scope) a pass of the run worked on
        self._lost = {}                              # (job, token, epoch) -> why the row is no longer the run's
        self._deferred = {}                          # (job, token) -> (epoch, store): left to a take under way
        self._stores = {}                            # job -> its takes' stores, newest last
        self._dirty = set()                          # jobs a release could not delete rows of
        self._seconds, self._generation = 0, itertools.count(1)

    def take(self, store, job_name, tokens, optional=(), *, seconds, policy="fail", timeout=0.0, scope=None):
        """
        The Lease of `tokens` (needed) and `optional` (prunable) through `store` (acquire_lease: rows the run holds
        are shared, not taken again). `scope`: the pass's, which no other pass of the run may work on meanwhile
        (LeaseHeldError). Hand it back with release().
        """
        keys, claim = [(job_name, token) for token in dict.fromkeys((*tokens, *optional))], object()
        with self._lock:
            if scope is not None:
                if (job_name, scope) in self._scopes:
                    raise LeaseHeldError("job %s: another pass of this run works on scope %s" % (
                        job_name, scope or "<none>"))
                self._scopes[(job_name, scope)] = claim
            self._taking.update(keys)
            self._seconds = max(self._seconds, int(seconds))
        lease = None
        try:
            lease = store.acquire_lease(job_name, self.owner, int(seconds), tokens=tokens, optional=optional,
                                        policy=policy, timeout=timeout)
        finally:
            self._taken(store, keys, lease, _Use(lease, store, scope, claim))
        return lease

    def _taken(self, store, keys, lease, use):
        job_name = keys[0][0] if keys else None
        with self._lock:
            self._taking.subtract(keys)
            self._taking += collections.Counter()    # drops the zero counts
            stores = self._stores.setdefault(job_name, [])
            stores[:] = [*(found for found in stores if found is not store), store]
            if lease is not None and lease.epoch:
                self._uses[id(lease)] = use
                if use.scope is not None:
                    self._ran.add((job_name, use.scope))
                now = self._clock()
                for token in lease.tokens:
                    key, epoch = (job_name, token), lease.epoch_of(token)
                    held = self._held.get(key)
                    if held is None or held.epoch != epoch:
                        held = self._held[key] = _Held(next(self._generation), epoch, now)
                    held.uses[id(lease)] = store
                    held.renewed = now
                if self._thread is None and not self._stop.is_set():
                    self._thread = threading.Thread(target=self._beat, name="streamwright-lease-heartbeat",
                                                    daemon=True)
                    self._thread.start()
            elif use.scope is not None and self._scopes.get((job_name, use.scope)) is use.claim:
                del self._scopes[(job_name, use.scope)]     # refused, or all pruned: it holds nothing
            settled = {key[1]: self._deferred.pop(key)[0] for key in keys
                       if key in self._deferred and not self._taking[key] and key not in self._held}
            for key in [key for key in keys if key in self._deferred and key in self._held]:
                del self._deferred[key]                    # taken again: in use
            if settled:                                    # released meanwhile and not taken again: deleted now
                self._delete(store, job_name, settled)

    def release(self, lease):
        """A take is done with `lease` (again: nothing): a token no take uses any more is released, its row deleted."""
        with self._lock:
            use = self._uses.pop(id(lease), None)
            if use is None:
                return
            job_name = lease.job_name
            if use.scope is not None and self._scopes.get((job_name, use.scope)) is use.claim:
                del self._scopes[(job_name, use.scope)]
            free = {}
            for token in lease.tokens:
                key = (job_name, token)
                held = self._held.get(key)
                if held is None or held.uses.pop(id(lease), None) is None or held.uses:
                    continue                         # lost and taken again since, or still in use
                del self._held[key]
                self._lost.pop((*key, held.epoch), None)
                if self._taking[key]:                # a take under way shares the row: it settles it
                    self._deferred[key] = (held.epoch, use.store)
                else:
                    free[token] = held.epoch
            if free:                                 # under the lock: no take of these tokens starts meanwhile
                self._delete(use.store, job_name, free)

    def _delete(self, store, job_name, epochs):
        """Deletes the run's rows {token: epoch} of the job (a failure is logged; close() deletes them)."""
        try:
            store.release_lease(Lease(job_name, self.owner, next(iter(epochs.values())), "", tokens=tuple(epochs),
                                      epochs=epochs))
        except Exception as exc:                     # e.g. a conflict, or its store is gone
            self._dirty.add(job_name)
            self._log("release_failed", error=self._redact(str(exc)))

    def ran(self, job_name):
        """The scopes passes of this run worked on (took their lease for)."""
        with self._lock:
            return frozenset(scope for job, scope in self._ran if job == job_name)

    def check(self, lease):
        """Raises StaleLeaseError when the heartbeat found a row of `lease` lost (taken over, or not renewed)."""
        with self._lock:
            lost = [(token, self._lost.get((lease.job_name, token, lease.epoch_of(token))))
                    for token in (lease.tokens if lease.epoch else ())]
        for token, reason in lost:
            if reason:
                raise StaleLeaseError("lease for %s (token %s, epoch %s) %s" % (
                    lease.job_name, token or "<job>", lease.epoch_of(token), reason))

    def close(self):
        """The run is over: the heartbeat stops, and rows the run still holds are deleted. It may take again."""
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join()
        with self._lock:
            left = {job for job, _ in (*self._held, *self._deferred)} | self._dirty
            stores = {job: list(reversed(self._stores.get(job, ()))) for job in left}
            self._reset()
            self._stop, self._thread = threading.Event(), None
        for job, candidates in stores.items():       # the newest store first: an ended pass's may be closed
            error = None
            for store in candidates:
                try:
                    store.release_owner(job, self.owner)
                    break
                except Exception as exc:
                    error = exc
            else:
                self._log("release_failed", error=self._redact(str(error or "no state store")))

    # --- the heartbeat --------------------------------------------------------------------------------------

    def _interval(self):
        return float(self.every) if self.every else max(1.0, self._seconds / 3.0)

    def _beats(self):
        stop, wait = self._stop, self._interval()
        while not stop.wait(wait):
            wait = self._renew()

    def _renew(self):
        """Renews every row of the run, a job at a time through its latest take's store; the wait until the next."""
        with self._lock:
            seconds = self._seconds
            snapshot = {key: (held.generation, next(reversed(held.uses.values()))) for key, held in self._held.items()}
        stores = {job: store for (job, _), (_, store) in snapshot.items()}
        started, renewed, failure = self._clock(), {}, None
        for job, store in stores.items():
            try:
                renewed[job] = store.renew_owner(job, self.owner, seconds)
            except Exception as exc:                 # e.g. a lock conflict with a contending take: retried soon
                failure = exc
        with self._lock:
            for key, (generation, _) in snapshot.items():
                held, tokens = self._held.get(key), renewed.get(key[0])
                if held is None or held.generation != generation:
                    continue                         # released (or lost and taken again) meanwhile
                if tokens is not None and key[1] in tokens:
                    held.renewed = started
                elif tokens is not None:
                    self._lost[(*key, held.epoch)] = "was taken over or has expired"
                elif started - held.renewed >= seconds:
                    self._lost[(*key, held.epoch)] = "could not be renewed for %d s: %s" % (
                        seconds, self._redact(str(failure)))
        if failure is None:
            return self._interval()
        self._log("lease_renewal_retried", error=self._redact(str(failure)))
        return min(self._interval(), self.RETRY_SECONDS)
