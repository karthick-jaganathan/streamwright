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
Leases (sw_leases): one row per token while it is held, with database-clock expiry. A take bumps the job's counter
first (its epoch, and a row lock that serializes the job's takes), then takes every token it needs at once. A token
held by another owner conflicts, and so does a lease token (`scope:` + a name) above or below one another owner
holds: `scope:a:b` sits under `scope:a`. A token the owner already holds keeps its epoch (a run's passes share it).
Release deletes the rows; renew_owner extends every row an owner holds (one heartbeat per run).
"""

import random
import time
from collections.abc import Mapping, Sequence
from typing import Any

from streamwright.core.jobs.state.protocol import LeaseHeldError, StateError
from streamwright.core.jobs.state.sql import LOG, SqlBase
from streamwright.core.jobs.types import Lease

__all__ = ["LEASE_PREFIX", "LOCK_POLICIES", "LeaseOperations", "lease_ancestors"]

LOCK_POLICIES = ("fail", "wait", "prune")
LEASE_PREFIX = "scope:"                  # a lease token (runtime.state.lease, else the scope); others are lock tokens
# waiting for a lease (policy wait): the first pause, its growth and its cap, in seconds
_WAIT_FIRST, _WAIT_FACTOR, _WAIT_MAX = 0.2, 1.6, 5.0


class _HeldError(Exception):
    """A take that found its tokens held: rolled back (the counter keeps its number), with the conflicts."""

    def __init__(self, conflicts, lease=None):
        super().__init__("held")
        self.conflicts, self.lease = conflicts, lease


def lease_ancestors(token):
    """The lease tokens `token` sits under: its name cut at each `:` (scope:a:b:c -> scope:a, scope:a:b)."""
    if not token.startswith(LEASE_PREFIX):
        return ()
    parts = token[len(LEASE_PREFIX):].split(":")
    return tuple(LEASE_PREFIX + ":".join(parts[:index]) for index in range(1, len(parts)))


def _like(text):
    return text.replace("!", "!!").replace("%", "!%").replace("_", "!_")


def _held_message(job_name: str, conflicts: Mapping[str, Mapping[str, Any]], what: str = "is held") -> str:
    if set(conflicts) == {""}:
        info = conflicts[""]
        return "job %s is held by %s until %s" % (job_name, info["owner_id"], info["expires_at"])

    def one(token, info):
        holder = info.get("token")
        via = " via %s" % holder if holder and holder != token else ""      # a lease above or below it
        return "%s (held%s by %s until %s)" % (token or "<job>", via, info["owner_id"], info["expires_at"])

    return "job %s lease %s: %s" % (job_name, what, ", ".join(one(token, info)
                                                             for token, info in sorted(conflicts.items())))


class LeaseOperations(SqlBase):
    # --- leases (sw_leases) ---------------------------------------------------------------------------------

    def acquire_lease(self, job_name: str, owner_id: str, ttl_seconds: int, *, tokens: Sequence[str] = ("",),
                      optional: Sequence[str] = (), policy: str = "fail", timeout: float = 0.0) -> Lease:
        """
        Takes `tokens` (all needed) and `optional` (wanted). When another owner holds one (or a lease above or below
        it): `fail` raises LeaseHeldError, `wait` retries (backing off, with jitter) until `timeout` seconds pass, and
        `prune` drops the held optional tokens (Lease.pruned_tokens) or, when a needed token is held, takes nothing
        and returns a lease with no tokens and epoch 0 (the run is skipped).
        """
        if policy not in LOCK_POLICIES:
            raise StateError("unknown lock policy %r (known: %s)" % (policy, ", ".join(LOCK_POLICIES)))
        needed = tuple(sorted(set(tokens or ("",))))
        wanted = tuple(sorted(set(optional) - set(needed)))
        everything = tuple(sorted(needed + wanted))      # one lock order for every worker: no deadlock
        deadline = time.monotonic() + max(0.0, float(timeout or 0.0))
        pause = _WAIT_FIRST

        def work(conn):
            epoch = self._next_epoch(conn, job_name)          # first: the job's takes run one at a time
            rows, conflicts = self._conflicts(conn, job_name, owner_id, everything)
            if conflicts and (policy != "prune" or any(token in conflicts for token in needed)):
                raise _HeldError(conflicts, Lease(job_name, owner_id, 0, "", tokens=(), pruned_tokens=everything)
                            if policy == "prune" else None)
            taken = tuple(token for token in everything if token not in conflicts)
            kept = self._take(conn, job_name, owner_id, ttl_seconds=ttl_seconds, epoch=epoch,
                              taken=[(token, rows.get(token)) for token in taken])
            expires = self._lease_rows(conn, job_name, taken[:1])[taken[0]][2]
            return Lease(job_name, owner_id, epoch, self._dialect.read_timestamp(expires), tokens=taken,
                         pruned_tokens=tuple(token for token in wanted if token in conflicts), epochs=kept), conflicts

        while True:
            try:
                lease, conflicts = self._run(work)
            except _HeldError as held:
                lease, conflicts = held.lease, held.conflicts
            if lease is not None:
                if lease.epoch == 0:
                    LOG.warning("%s; skipping the run (lock policy prune)",
                                _held_message(job_name, {t: c for t, c in conflicts.items() if t in needed}))
                elif lease.pruned_tokens:
                    LOG.warning("%s; pruned (lock policy prune)",
                                _held_message(job_name, {t: conflicts[t] for t in lease.pruned_tokens}))
                return lease
            remaining = deadline - time.monotonic()
            if policy != "wait" or remaining <= 0:
                raise LeaseHeldError(_held_message(job_name, conflicts, "wait timed out" if policy == "wait"
                                                   else "is held"), conflicts=conflicts)
            self._sleep(min(remaining, pause * random.uniform(0.5, 1.0)))
            pause = min(_WAIT_MAX, pause * _WAIT_FACTOR)

    def _conflicts(self, conn, job_name, owner_id, tokens):
        """
        (the tokens' rows, {token: who holds it or a lease above or below it}): other owners' unexpired rows. Their
        expired rows above or below a token are deleted, so a run whose row expired can never renew it back.
        """
        rows = self._lease_rows(conn, job_name, tokens, self._dialect.update_lock)
        conflicts = {token: {"owner_id": row[0], "expires_at": self._dialect.read_timestamp(row[2])}
                     for token, row in rows.items() if row[3] and row[0] != owner_id}
        gone = set()
        for token in tokens:
            if token in conflicts or not token.startswith(LEASE_PREFIX):
                continue
            above = lease_ancestors(token)
            where = "token LIKE ? ESCAPE '!'" + (" OR token IN (%s)" % self._marks(above) if above else "")
            found = self._x(conn, "SELECT token, worker_id, expires_at, CASE WHEN expires_at > {now} THEN 1 ELSE 0 "
                                  "END FROM {sw_leases} WHERE job_name = ? AND worker_id <> ? AND (" + where +
                                  ") ORDER BY token" + self._dialect.update_lock,
                            (job_name, owner_id, _like(token) + ":%", *above)).fetchall()
            held = [row for row in found if int(row[3])]
            gone.update(row[0] for row in found if not int(row[3]))
            if held:
                conflicts[token] = {"owner_id": held[0][1], "expires_at": self._dialect.read_timestamp(held[0][2]),
                                    "token": held[0][0]}
        if gone:
            self._x(conn, "DELETE FROM {sw_leases} WHERE job_name = ? AND worker_id <> ? AND expires_at <= {now} AND "
                          "token IN (%s)" % self._marks(sorted(gone)), (job_name, owner_id, *sorted(gone)))
        return rows, conflicts

    def _take(self, conn, job_name, owner_id, *, ttl_seconds, epoch, taken):
        """Takes each (token, its row or None): a row the owner holds keeps its epoch; {token: kept epoch}."""
        kept = {}
        for token, row in taken:
            if row is not None and row[3] and row[0] == owner_id:
                kept[token] = row[1]
                self._x(conn, "UPDATE {sw_leases} SET expires_at = {expires}, updated_at = {now} WHERE job_name = ? "
                              "AND token = ?", (int(ttl_seconds), job_name, token))
                continue
            self._x(conn, "INSERT INTO {sw_leases} (job_name, token, worker_id, epoch, acquired_at, expires_at, "
                          "created_at, updated_at) VALUES (?, ?, ?, ?, {now}, {expires}, {now}, {now}) " +
                    self._dialect.conflict_update(("job_name", "token"),
                                                  ("worker_id", "epoch", "acquired_at", "expires_at", "updated_at")),
                    (job_name, token, owner_id, epoch, int(ttl_seconds)))
        return {token: value for token, value in kept.items() if value != epoch}

    def renew_owner(self, job_name: str, owner_id: str, ttl_seconds: int) -> set[str]:
        """
        Extends every unexpired row `owner_id` holds of the job (a run's heartbeat); the tokens it still holds. An
        expired row is not extended: another run may have relied on it being gone.
        """
        def work(conn):
            self._lock_counter(conn, job_name)
            held = [row[0] for row in self._x(conn, "SELECT token FROM {sw_leases} WHERE job_name = ? AND worker_id "
                                                    "= ? AND expires_at > {now} ORDER BY token" +
                                              self._dialect.update_lock, (job_name, owner_id)).fetchall()]
            if held:
                self._x(conn, "UPDATE {sw_leases} SET expires_at = {expires}, updated_at = {now} WHERE job_name = ? "
                              "AND worker_id = ? AND token IN (%s)" % self._marks(held),
                        (int(ttl_seconds), job_name, owner_id, *held))
            return set(held)

        return self._run(work)

    def check_lease(self, lease: Lease) -> None:
        """Raises StaleLeaseError unless every token of `lease` is still held, unexpired, at its epoch."""
        self._run(lambda conn: self._check(conn, lease, unexpired=True))

    def release_lease(self, lease: Lease) -> None:
        """Deletes the lease's rows (those it still holds): a lease row lives while it is held."""
        def work(conn):
            self._lock_counter(conn, lease.job_name)
            for token in sorted(lease.tokens or ("",)):
                self._x(conn, "DELETE FROM {sw_leases} WHERE job_name = ? AND token = ? AND epoch = ? AND "
                              "worker_id = ?", (lease.job_name, token, lease.epoch_of(token), lease.owner_id))

        if lease.epoch:
            self._run(work)

    def release_owner(self, job_name: str, owner_id: str) -> None:
        """Deletes every row `owner_id` holds of the job (a run that ends lets go of all it still holds)."""
        def work(conn):
            self._lock_counter(conn, job_name)
            self._x(conn, "DELETE FROM {sw_leases} WHERE job_name = ? AND worker_id = ?", (job_name, owner_id))

        self._run(work)

    def purge_leases(self, job_name: str, older_than: Any) -> int:
        """Deletes the rows that expired before `older_than` (their runs died): nobody holds them."""
        cutoff = self._dialect.timestamp_parameter(older_than)

        def work(conn):
            self._lock_counter(conn, job_name)
            found = self._x(conn, "SELECT COUNT(*) FROM {sw_leases} WHERE job_name = ? AND expires_at < ?",
                            (job_name, cutoff)).fetchone()[0]
            self._x(conn, "DELETE FROM {sw_leases} WHERE job_name = ? AND expires_at < ?", (job_name, cutoff))
            return int(found or 0)

        return self._run(work)

    def _lease_dict(self, job_name: str, token: str, row: tuple) -> dict[str, Any]:
        return {"job_name": job_name, "token": token, "owner_id": row[0], "epoch": row[1],
                "expires_at": self._dialect.read_timestamp(row[2]), "held": row[3]}

    def get_lease(self, job_name: str, token: str = "") -> dict[str, Any] | None:
        rows = self._run(lambda conn: self._lease_rows(conn, job_name, (token,)))
        return self._lease_dict(job_name, token, rows[token]) if token in rows else None

    def list_leases(self, job_name: str) -> list[dict[str, Any]]:
        """Every lease token of the job held now (or left by a run that died, expired), by token."""
        def work(conn):
            return self._x(conn, "SELECT token, worker_id, epoch, expires_at, CASE WHEN expires_at > {now} THEN 1 "
                                 "ELSE 0 END FROM {sw_leases} WHERE job_name = ? ORDER BY token",
                           (job_name,)).fetchall()

        return [self._lease_dict(job_name, row[0], (row[1], int(row[2]), row[3], bool(int(row[4]))))
                for row in self._run(work)]
