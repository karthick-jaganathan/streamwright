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
The call-step cache of a state store (sw_cache and sw_cache_parts; streamwright.core.jobs.call_cache), on the
database's clock. A run claims a missing or expired answer: a new row with epoch 1 (the primary key lets one run
win), or the expired row with one more epoch while no claim holds it. It stores the parts with that epoch as their
generation (each part renews the claim), then switches the row to them, fenced by the epoch: a run that lost its claim
switches nothing and deletes its parts. The previous generation stays until the next switch, so a run reading it as it
is replaced reads on; older ones are deleted. A failed refresh releases the claim and deletes its parts.
"""

from typing import Any

from streamwright.core.jobs.state.tables import KEY_LEN

__all__ = ["CacheOperations"]

_DELETE_CHUNK = 500                     # keys per DELETE ... IN (...): within every database's parameter limit
# expired (or a claim that never stored an answer and lapsed) before the cutoff, and no refresh under way
_PURGED = ("SELECT cache_key FROM {sw_cache} WHERE job_name = ? AND (expires_at < ? OR (expires_at IS NULL AND "
           "refresh_until < ?)) AND (refresh_until IS NULL OR refresh_until < {now})")

_ENTRY = ("SELECT generation, record_count, part_count, epoch, step, label, fetched_at, expires_at, refresh_owner, "
          "CASE WHEN expires_at > {now} THEN 1 ELSE 0 END, CASE WHEN expires_at > {ago} THEN 1 ELSE 0 END, "
          "CASE WHEN refresh_until > {now} THEN 1 ELSE 0 END, cache_key, job_name, stored_bytes FROM {sw_cache} ")


class CacheOperations:
    """The cache operations of SqlStateStore."""

    def _entry(self, row: Any) -> dict[str, Any]:
        read = self._dialect.read_timestamp
        return {"generation": None if row[0] is None else int(row[0]), "record_count": int(row[1] or 0),
                "part_count": int(row[2] or 0), "epoch": int(row[3] or 0), "step": row[4], "label": row[5],
                "fetched_at": read(row[6]), "expires_at": read(row[7]), "refreshing": bool(row[11]),
                "fresh": bool(row[9]), "usable": bool(row[10]), "cache_key": row[12], "job_name": row[13],
                "stored_bytes": int(row[14] or 0)}

    def cache_entry(self, job_name: str, key: str, stale_seconds: float = 0.0) -> dict[str, Any] | None:
        """The answer of `key`: its generation and counts, `fresh` (not expired), `usable` (expired less than
        `stale_seconds` ago) and `refreshing` (a claim holds it); None when there is none."""
        row = self._run(lambda conn: self._x(conn, _ENTRY + "WHERE job_name = ? AND cache_key = ?",
                                             (float(stale_seconds), job_name, key)).fetchone())
        return None if row is None else self._entry(row)

    def cache_claim(self, job_name: str, key: str, *, step: str, label: str | None, owner: str,
                    claim_seconds: float) -> int | None:
        """Takes the refresh of a missing or expired answer no claim holds: its epoch, else None."""
        def work(conn):
            row = self._x(conn, "SELECT epoch, CASE WHEN expires_at > {now} THEN 1 ELSE 0 END, CASE WHEN "
                                "refresh_until > {now} THEN 1 ELSE 0 END FROM {sw_cache} WHERE job_name = ? AND "
                                "cache_key = ?", (job_name, key)).fetchone()
            if row is None:
                self._x(conn, "INSERT INTO {sw_cache} (job_name, cache_key, step, label, epoch, refresh_owner, "
                              "refresh_until, record_count, part_count, stored_bytes, created_at, updated_at) VALUES "
                              "(?, ?, ?, ?, 1, ?, {expires}, 0, 0, 0, {now}, {now}) "
                              + self._dialect.conflict_ignore(("job_name", "cache_key")),
                        (job_name, key, step, (label or "")[:KEY_LEN], owner, float(claim_seconds)))
            elif row[1] or row[2]:
                return None
            else:
                self._x(conn, "UPDATE {sw_cache} SET epoch = epoch + 1, refresh_owner = ?, refresh_until = {expires}, "
                              "updated_at = {now} WHERE job_name = ? AND cache_key = ? AND epoch = ?",
                        (owner, float(claim_seconds), job_name, key, int(row[0])))
            found = self._x(conn, "SELECT epoch, refresh_owner FROM {sw_cache} WHERE job_name = ? AND cache_key = ?",
                            (job_name, key)).fetchone()
            return int(found[0]) if found is not None and found[1] == owner else None

        return self._run(work)

    def cache_put_part(self, job_name: str, key: str, generation: int, part: int, *, blob: bytes, count: int,
                       claim_seconds: float) -> None:
        """Stores one part of a refresh (generation: its claim's epoch) and renews the claim."""
        def work(conn):
            self._x(conn, "INSERT INTO {sw_cache_parts} (job_name, cache_key, generation, part, records, record_count, "
                          "created_at) VALUES (?, ?, ?, ?, ?, ?, {now})",
                    (job_name, key, int(generation), int(part), bytes(blob), int(count)))
            self._x(conn, "UPDATE {sw_cache} SET refresh_until = {expires} WHERE job_name = ? AND cache_key = ? AND "
                          "epoch = ?", (float(claim_seconds), job_name, key, int(generation)))

        self._run(work)

    def cache_switch(self, job_name: str, key: str, epoch: int, *, ttl_seconds: float | None, records: int,
                     parts: int, stored_bytes: int) -> bool:
        """Makes a refresh's parts the answer, fresh for `ttl_seconds`; False (its parts deleted) when it lost its
        claim. Generations older than the previous one are deleted."""
        def work(conn):
            row = self._x(conn, "SELECT generation FROM {sw_cache} WHERE job_name = ? AND cache_key = ? AND epoch = ?",
                          (job_name, key, int(epoch))).fetchone()
            if row is None:
                self._x(conn, "DELETE FROM {sw_cache_parts} WHERE job_name = ? AND cache_key = ? AND generation = ?",
                        (job_name, key, int(epoch)))
                return False
            self._x(conn, "UPDATE {sw_cache} SET generation = ?, record_count = ?, part_count = ?, stored_bytes = ?, "
                          "fetched_at = {now}, expires_at = {expires}, refresh_owner = NULL, refresh_until = NULL, "
                          "updated_at = {now} WHERE job_name = ? AND cache_key = ? AND epoch = ?",
                    (int(epoch), int(records), int(parts), int(stored_bytes), float(ttl_seconds or 0), job_name, key,
                     int(epoch)))
            kept = [int(epoch)] + ([] if row[0] is None else [int(row[0])])
            self._x(conn, "DELETE FROM {sw_cache_parts} WHERE job_name = ? AND cache_key = ? AND generation NOT IN "
                          "(%s)" % self._marks(kept), (job_name, key, *kept))
            return True

        return self._run(work)

    def cache_release(self, job_name: str, key: str, epoch: int) -> None:
        """Gives a failed refresh up: its claim is freed and its parts deleted."""
        def work(conn):
            self._x(conn, "UPDATE {sw_cache} SET refresh_owner = NULL, refresh_until = NULL, updated_at = {now} "
                          "WHERE job_name = ? AND cache_key = ? AND epoch = ?", (job_name, key, int(epoch)))
            self._x(conn, "DELETE FROM {sw_cache_parts} WHERE job_name = ? AND cache_key = ? AND generation = ?",
                    (job_name, key, int(epoch)))

        self._run(work)

    def cache_part(self, job_name: str, key: str, generation: int, part: int) -> bytes | None:
        """One part of an answer, or None when it is gone (the answer was replaced twice since)."""
        row = self._run(lambda conn: self._x(
            conn, "SELECT records FROM {sw_cache_parts} WHERE job_name = ? AND cache_key = ? AND generation = ? AND "
                  "part = ?", (job_name, key, int(generation), int(part))).fetchone())
        return None if row is None else bytes(row[0])

    def cache_list(self, job_name: str | None = None) -> list[dict[str, Any]]:
        """The cached answers (of one job), by job, step and label."""
        where, args = ("WHERE job_name = ? ", (0.0, job_name)) if job_name else ("", (0.0,))
        rows = self._run(lambda conn: self._x(conn, _ENTRY + where + "ORDER BY job_name, step, label",
                                              args).fetchall())
        return [self._entry(row) for row in rows]

    def cache_clear(self, job_name: str, step: str | None = None) -> int:
        """Deletes a job's cached answers (of one step), parts included; how many."""
        where, args = ("job_name = ? AND step = ?", (job_name, step)) if step else ("job_name = ?", (job_name,))

        def work(conn):
            return self._delete_answers(conn, job_name, "SELECT cache_key FROM {sw_cache} WHERE " + where, args)

        return self._run(work)

    def cache_purge(self, job_name: str, older_than: Any) -> int:
        """
        Deletes a job's answers expired before `older_than` (an aware datetime) that no refresh holds, its claims that
        never stored an answer and lapsed before then, and its parts stored before then of no answer and no refresh
        under way; how many answers.
        """
        cutoff = self._dialect.timestamp_parameter(older_than)

        def work(conn):
            purged = self._delete_answers(conn, job_name, _PURGED, (job_name, cutoff, cutoff))
            self._x(conn, "DELETE FROM {sw_cache_parts} WHERE job_name = ? AND created_at < ? AND NOT EXISTS (SELECT 1 "
                          "FROM {sw_cache} c WHERE c.job_name = {sw_cache_parts}.job_name AND c.cache_key = "
                          "{sw_cache_parts}.cache_key AND (c.generation = {sw_cache_parts}.generation OR (c.epoch = "
                          "{sw_cache_parts}.generation AND c.refresh_until > {now})))", (job_name, cutoff))
            return purged

        return self._run(work)

    def _delete_answers(self, conn: Any, job_name: str, select: str, args: tuple) -> int:
        """Deletes the answers (and parts) of a job whose keys `select` returns, in chunks; how many."""
        keys = [row[0] for row in self._x(conn, select, args).fetchall()]
        for start in range(0, len(keys), _DELETE_CHUNK):
            chunk = keys[start:start + _DELETE_CHUNK]
            for table in ("sw_cache_parts", "sw_cache"):
                self._x(conn, "DELETE FROM {%s} WHERE job_name = ? AND cache_key IN (%s)" % (
                    table, self._marks(chunk)), (job_name, *chunk))
        return len(keys)
