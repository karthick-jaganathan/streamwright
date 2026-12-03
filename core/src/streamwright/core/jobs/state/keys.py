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
Job keys (sw_job_keys): a batch claims its key in the transaction that creates it, so a key is claimed once per scope
(or per job, `key_scope` ''), whatever leases two runs hold. Completed: done, kept until `keep_job_keys` after (the
seconds pinned in the batch's manifest), else kept. Abandoned having sent nothing (no receipt, no outbox row past
pending): the key is released, so the work can run again; having sent something: done, so it does not run twice.
The keys outlive their batches: purge deletes a batch, not the fact that its work was done.
"""

from collections.abc import Mapping, Sequence
from typing import Any

from streamwright.core.jobs.state.protocol import TERMINAL_STATUSES, JobKeyTakenError, StateError
from streamwright.core.jobs.state.sql import SqlBase
from streamwright.core.jobs.types import Lease

__all__ = ["KEEP_JOB_KEYS", "KeyOperations"]

KEEP_JOB_KEYS = "keep_job_keys"          # a batch manifest's key: how long its key is kept once done, in seconds


class KeyOperations(SqlBase):
    # --- job keys (sw_job_keys) ---------------------------------------------------------------------------------

    def _claim_key(self, conn: Any, job_name: str, key_scope: str, job_key: str, batch_id: str) -> None:
        """Claims `job_key` for the new batch, or raises JobKeyTakenError naming the batch that has it."""
        self._x(conn, "INSERT INTO {sw_job_keys} (job_name, key_scope, job_key, job_id, status, keep_until, "
                      "created_at, updated_at) VALUES (?, ?, ?, ?, 'held', NULL, {now}, {now}) " +
                self._dialect.conflict_ignore(("job_name", "key_scope", "job_key")),
                (job_name, key_scope, job_key, batch_id))
        found = self._x(conn, "SELECT job_id, status FROM {sw_job_keys} WHERE job_name = ? AND key_scope = ? AND "
                              "job_key = ?", (job_name, key_scope, job_key)).fetchone()
        if found[0] != batch_id:
            raise JobKeyTakenError("job key %r is %s by batch %s" % (
                job_key, "done" if found[1] == "done" else "held", found[0]), found[0])

    def _finish_key(self, conn: Any, job_name: str, batch_id: str, manifest: Mapping[str, Any]) -> None:
        """The key of a completed batch: done, kept until keep_job_keys from now (or for good)."""
        keep = manifest.get(KEEP_JOB_KEYS) if isinstance(manifest, Mapping) else None
        if keep:
            self._x(conn, "UPDATE {sw_job_keys} SET status = 'done', keep_until = {expires}, updated_at = {now} "
                          "WHERE job_name = ? AND job_id = ?", (int(keep), job_name, batch_id))
        else:
            self._x(conn, "UPDATE {sw_job_keys} SET status = 'done', updated_at = {now} WHERE job_name = ? AND "
                          "job_id = ?", (job_name, batch_id))

    def _abandon_key(self, conn: Any, job_name: str, batch_id: str) -> None:
        """The key of an abandoned batch: released when it sent nothing, else done (its work must not run twice)."""
        sent = self._x(conn, "SELECT (SELECT COUNT(*) FROM {sw_receipts} WHERE job_name = ? AND job_id = ?) + "
                             "(SELECT COUNT(*) FROM {sw_events} WHERE job_name = ? AND job_id = ? AND status <> "
                             "'pending')", (job_name, batch_id, job_name, batch_id)).fetchone()[0]
        if int(sent or 0):
            self._x(conn, "UPDATE {sw_job_keys} SET status = 'done', updated_at = {now} WHERE job_name = ? AND "
                          "job_id = ?", (job_name, batch_id))
            return
        self._x(conn, "DELETE FROM {sw_job_keys} WHERE job_name = ? AND job_id = ?", (job_name, batch_id))
        self._x(conn, "UPDATE {sw_jobs} SET job_key = NULL WHERE job_name = ? AND job_id = ?", (job_name, batch_id))

    def find_batch_by_job_key(self, job_name: str, job_key: str, scope: str = "") -> dict[str, Any] | None:
        """
        The batch that claimed `job_key` where it is unique (`scope`: the batch's scope, or '' for the whole job), or
        None; a purged batch's key gives {batch_id, job_key, status} alone.
        """
        found = self._run(lambda conn: self._x(conn, "SELECT job_id, status FROM {sw_job_keys} WHERE job_name = ? "
                                                     "AND key_scope = ? AND job_key = ?",
                                               (job_name, scope, job_key)).fetchone())
        if found is None:
            return None
        return self.get_batch(job_name, found[0]) or {"batch_id": found[0], "job_key": job_key, "status": found[1]}

    def forget_job_key(self, lease: Lease, job_key: str, scope: str = "") -> list[str]:
        """
        Releases `job_key` where it is unique (`scope`, or '' for the whole job), so a run with it works again; the
        job ids that held it. StateError while its batch is not finished: it is retried or abandoned first.
        """
        def work(conn):
            self._check(conn, lease)
            found = self._x(conn, "SELECT job_id FROM {sw_job_keys} WHERE job_name = ? AND key_scope = ? AND "
                                  "job_key = ?", (lease.job_name, scope, job_key)).fetchone()
            held = [found[0]] if found else []
            rows = self._x(conn, "SELECT job_id, status FROM {sw_jobs} WHERE job_name = ? AND job_key = ? AND "
                                 "(scope = ? OR job_id IN (%s)) ORDER BY sequence" % (self._marks(held or [""])),
                           (lease.job_name, job_key, scope, *(held or [""]))).fetchall()
            unfinished = ["%s (%s)" % (row[0], row[1]) for row in rows if row[1] not in TERMINAL_STATUSES]
            if unfinished:
                raise StateError("job key %r is held by an unfinished batch: %s; retry or abandon it first" % (
                    job_key, ", ".join(unfinished)))
            self._x(conn, "DELETE FROM {sw_job_keys} WHERE job_name = ? AND key_scope = ? AND job_key = ?",
                    (lease.job_name, scope, job_key))
            ids = list(dict.fromkeys([*held, *(row[0] for row in rows)]))
            if ids:
                self._x(conn, "UPDATE {sw_jobs} SET job_key = NULL, updated_at = {now} WHERE job_name = ? AND "
                              "job_id IN (%s)" % self._marks(ids), (lease.job_name, *ids))
            return ids

        return self._run(work)

    def list_job_keys(self, job_name: str, *, scope: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        """The job's keys (of one key scope, or all), newest first: key, where it is unique, batch, status."""
        where, args = "job_name = ?", [job_name]
        if scope is not None:
            where, args = where + " AND key_scope = ?", [*args, scope]
        rows = self._run(lambda conn: self._x(
            conn, "SELECT key_scope, job_key, job_id, status, keep_until, created_at, updated_at FROM {sw_job_keys} "
                  "WHERE " + where + " ORDER BY updated_at DESC, job_key LIMIT %d" % int(limit), args).fetchall())
        read = self._dialect.read_timestamp
        return [{"scope": row[0], "job_key": row[1], "batch_id": row[2], "status": row[3],
                 "keep_until": read(row[4]), "created_at": read(row[5]), "updated_at": read(row[6])}
                for row in rows]

    def job_keys_of(self, job_name: str, batch_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        """{job id: {scope (where the key is unique), job_key, status}} of the keys these batches still claim."""
        def read(conn):
            rows = []
            for chunk in self._chunks(list(dict.fromkeys(batch_ids)), 1, fixed=1):
                rows.extend(self._x(conn, "SELECT job_id, key_scope, job_key, status FROM {sw_job_keys} WHERE "
                                          "job_name = ? AND job_id IN (%s)" % self._marks(chunk),
                                    (job_name, *chunk)).fetchall())
            return rows

        if not batch_ids:
            return {}
        return {row[0]: {"scope": row[1] or "", "job_key": row[2], "status": row[3]} for row in self._run(read)}

    def purge_job_keys(self, job_name: str) -> int:
        """Deletes the done keys whose keep_job_keys has passed; how many."""
        def work(conn):
            where = "job_name = ? AND status = 'done' AND keep_until IS NOT NULL AND keep_until < {now}"
            count = self._x(conn, "SELECT COUNT(*) FROM {sw_job_keys} WHERE " + where, (job_name,)).fetchone()[0]
            self._x(conn, "DELETE FROM {sw_job_keys} WHERE " + where, (job_name,))
            return int(count or 0)

        return self._run(work)
