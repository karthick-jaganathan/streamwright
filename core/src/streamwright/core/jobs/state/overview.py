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
Read-only views across every job of a state store (`streamwright console`): each job and scope's latest batch (a
light index of all of them, then a page of them in full), batch counts since a time, the last success, rows whose
outcome is unknown, rows rejected in the newest batches, and every lease. Plain SQL every dialect runs (no window
functions), bounded by the store's indexes; reads of a page narrow to its jobs.
"""

from collections.abc import Sequence
from typing import Any

from streamwright.core.jobs.state.conditions import LEASE_FIELDS, condition_sql
from streamwright.core.jobs.state.sql import SqlBase
from streamwright.core.runtime.error_rules import UNCLASSIFIED

__all__ = ["OverviewOperations"]


class OverviewOperations(SqlBase):
    """Reads for the console; the store's own methods (`_batch`, `_run`, `_x`) do the rest."""

    _batch_columns = ""                           # the store's batch columns, in its `_batch` order

    def _aliased(self, alias: str) -> str:
        return ", ".join("%s.%s" % (alias, column.strip()) for column in self._batch_columns.split(","))

    def latest_index(self) -> list[dict[str, Any]]:
        """
        Every job and scope's newest batch, light (no limit: the console filters, sorts and pages them): job_name,
        scope, batch_id, status, created_at, finished_at, duration_ms, rows_written, lease (the lease it ran under).
        """
        read = self._dialect.read_timestamp
        rows = self._run(lambda conn: self._x(
            conn, "SELECT j.job_name, j.scope, j.job_id, j.status, j.created_at, j.duration_ms, j.rows_written, "
                  "j.lease, j.finished_at "
                  "FROM {sw_jobs} j JOIN (SELECT job_name, scope, MAX(sequence) AS top FROM {sw_jobs} "
                  "GROUP BY job_name, scope) k ON k.job_name = j.job_name AND k.scope = j.scope AND j.sequence = k.top",
            ()).fetchall())
        return [{"job_name": row[0], "scope": row[1] or "", "batch_id": row[2], "status": row[3],
                 "created_at": read(row[4]), "duration_ms": None if row[5] is None else int(row[5]),
                 "rows_written": int(row[6] or 0), "lease": row[7] or "", "finished_at": read(row[8])} for row in rows]

    def batches_by_id(self, job_name: str, batch_ids: Sequence[str]) -> list[dict[str, Any]]:
        """Batches of one job by id, in full (as find_batches gives them)."""
        if not batch_ids:
            return []
        rows = self._run(lambda conn: self._x(
            conn, "SELECT job_name, " + self._batch_columns + " FROM {sw_jobs} WHERE job_name = ? AND job_id IN (%s)"
                  % self._marks(batch_ids), (job_name, *batch_ids)).fetchall())
        return [dict(self._batch(row[1:]), job_name=row[0]) for row in rows]

    def _of_jobs(self, job_names: Sequence[str] | None, column: str = "job_name") -> tuple[str, tuple[Any, ...]]:
        """The condition (and its arguments) narrowing a read to `job_names` (None: every job)."""
        if job_names is None:
            return "", ()
        return " AND %s IN (%s)" % (column, self._marks(job_names) if job_names else "NULL"), tuple(job_names)

    def batch_counts(self, since: Any, job_names: Sequence[str] | None = None) -> dict[tuple[str, str], dict[str, int]]:
        """{(job, scope): {status: batches}} of the batches made since `since` (an aware datetime), of `job_names`."""
        narrow, names = self._of_jobs(job_names)
        rows = self._run(lambda conn: self._x(
            conn, "SELECT job_name, scope, status, COUNT(*) FROM {sw_jobs} WHERE created_at >= ?" + narrow +
                  " GROUP BY job_name, scope, status", (self._dialect.timestamp_parameter(since), *names)).fetchall())
        found: dict[tuple[str, str], dict[str, int]] = {}
        for job_name, scope, status, count in rows:
            found.setdefault((job_name, scope or ""), {})[status] = int(count)
        return found

    def last_completed(self, job_names: Sequence[str] | None = None) -> dict[tuple[str, str], Any]:
        """{(job, scope): when its last completed batch finished}, of `job_names`."""
        read = self._dialect.read_timestamp
        narrow, names = self._of_jobs(job_names)
        rows = self._run(lambda conn: self._x(
            conn, "SELECT job_name, scope, MAX(finished_at) FROM {sw_jobs} WHERE status = 'completed'" + narrow +
                  " GROUP BY job_name, scope", names).fetchall())
        return {(job_name, scope or ""): read(finished) for job_name, scope, finished in rows}

    def unsettled_events(self, job_names: Sequence[str] | None = None
                         ) -> dict[tuple[str, str], dict[str, dict[str, int]]]:
        """
        {(job, scope): {job id: {status: rows}}} of outbox rows not settled: pending, or in flight (a call whose outcome
        is unknown), of `job_names` (the outbox's index starts with the job). An abandoned batch's rows are left out:
        nobody resends them.
        """
        narrow, names = self._of_jobs(job_names, "e.job_name")
        rows = self._run(lambda conn: self._x(
            conn, "SELECT e.job_name, j.scope, e.job_id, e.status, COUNT(*) FROM {sw_events} e JOIN {sw_jobs} j "
                  "ON j.job_name = e.job_name AND j.job_id = e.job_id WHERE e.status IN ('pending', 'in_flight') "
                  "AND j.status <> 'abandoned'" + narrow +
                  " GROUP BY e.job_name, j.scope, e.job_id, e.status", names).fetchall())
        found: dict[tuple[str, str], dict[str, dict[str, int]]] = {}
        for job_name, scope, batch_id, status, count in rows:
            found.setdefault((job_name, scope or ""), {}).setdefault(batch_id, {})[status] = int(count)
        return found

    def rejected_rows(self, job_names: Sequence[str] | None = None) -> dict[tuple[str, str], int]:
        """
        {(job, job id): rows} of apply rows the destination rejected (`failed`) in each job and scope's newest batch,
        of `job_names`: let through, such a batch completes all the same. Rows an operator skipped (their outcome
        unknown) and rows an error rule ignored (known rejections) are not counted. The newest batches alone are read,
        by the outbox's key.
        """
        narrow, names = self._of_jobs(job_names, "e.job_name")
        rows = self._run(lambda conn: self._x(
            conn, "SELECT e.job_name, e.job_id, COUNT(*) FROM {sw_jobs} j JOIN (SELECT job_name, scope, MAX(sequence) "
                  "AS top FROM {sw_jobs} GROUP BY job_name, scope) k ON k.job_name = j.job_name AND k.scope = j.scope "
                  "AND j.sequence = k.top JOIN {sw_events} e ON e.job_name = j.job_name AND e.job_id = j.job_id "
                  "WHERE e.status = 'failed' AND COALESCE(e.error_code, '') <> 'UNKNOWN_OUTCOME' AND COALESCE(%s, '') "
                  "<> 'ignore'" % self._dialect.json_text("e.result", "then") + narrow +
                  " GROUP BY e.job_name, e.job_id", names).fetchall())
        return {(job_name, batch_id): int(count) for job_name, batch_id, count in rows}

    def rejected_tags(self, job_name: str, batch_ids: Sequence[str]) -> dict[str, dict[tuple[str, str], int]]:
        """
        {job id: {(tag, then): rows}} of the rejected rows of a job's batches (a page's), by the tag and decision their
        error rules gave them; a row from before error rules is (unclassified, continue). Skipped rows are left out.
        """
        if not batch_ids:
            return {}
        tag, then = self._dialect.json_text("result", "tag"), self._dialect.json_text("result", "then")
        rows = self._run(lambda conn: self._x(
            conn, "SELECT job_id, %s, %s, COUNT(*) FROM {sw_events} WHERE job_name = ? AND job_id IN (%s) "
                  "AND status = 'failed' AND COALESCE(error_code, '') <> 'UNKNOWN_OUTCOME' GROUP BY job_id, %s, %s"
                  % (tag, then, self._marks(batch_ids), tag, then), (job_name, *batch_ids)).fetchall())
        found: dict[str, dict[tuple[str, str], int]] = {}
        for batch_id, row_tag, row_then, count in rows:
            key = (row_tag or UNCLASSIFIED, row_then or "continue")
            found.setdefault(batch_id, {})[key] = found.get(batch_id, {}).get(key, 0) + int(count)
        return found

    def all_leases(self, conditions: Sequence[Any] = ()) -> list[dict[str, Any]]:
        """
        Every lease token of every job (that meets `conditions`, on LEASE_FIELDS): its holder, epoch, expiry and whether
        it is held now.
        """
        where, args = condition_sql(conditions, LEASE_FIELDS)
        rows = self._run(lambda conn: self._x(
            conn, "SELECT job_name, token, worker_id, epoch, expires_at, "
                  "CASE WHEN expires_at > {now} THEN 1 ELSE 0 END FROM {sw_leases} %sORDER BY job_name, token" % (
                      "WHERE %s " % " AND ".join(where) if where else ""), tuple(args)).fetchall())
        return [self._lease_dict(row[0], row[1], (row[2], int(row[3] or 0), row[4], bool(int(row[5]))))
                for row in rows]

    def batch_outbox(self, job_name: str, batch_id: str, statuses: Sequence[str], limit: int) -> list[dict[str, Any]]:
        """A batch's outbox rows of `statuses` without their payloads or results: output, row, status, attempts,
        error, and a rejected row's tag and then (its error rules')."""
        rows = self._run(lambda conn: self._x(
            conn, "SELECT target, sequence, status, attempts, error_code, error_message, %s, %s FROM {sw_events} "
                  "WHERE job_name = ? AND job_id = ? AND status IN (%s) ORDER BY target, sequence LIMIT ?" % (
                      self._dialect.json_text("result", "tag"), self._dialect.json_text("result", "then"),
                      self._marks(statuses)), (job_name, batch_id, *statuses, int(limit))).fetchall())
        return [{"output": row[0], "row": int(row[1]) + 1, "status": row[2], "attempts": int(row[3] or 0),
                 "error_code": row[4], "error_message": row[5], "tag": row[6], "then": row[7]} for row in rows]

    def outbox_counts(self, job_name: str, batch_id: str) -> dict[str, dict[str, int]]:
        """{output: {status: rows}} of a batch's outbox."""
        rows = self._run(lambda conn: self._x(
            conn, "SELECT target, status, COUNT(*) FROM {sw_events} WHERE job_name = ? AND job_id = ? "
                  "GROUP BY target, status", (job_name, batch_id)).fetchall())
        found: dict[str, dict[str, int]] = {}
        for output, status, count in rows:
            found.setdefault(output, {})[status] = int(count)
        return found
