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
Reads across a set of one job's batches, for the console's run and job pages: the batches a run made or resumed (by
its request id), or those made in a period. Their counts, the rows they wrote, their outbox by output and status, the
rows not applied and those rows' errors grouped - what a batch page shows of one batch. One subquery picks the batches;
plain SQL every dialect runs, narrowed by the job (the tables' keys start with it).
"""

from collections.abc import Sequence
from typing import Any

from streamwright.core.jobs.state.sql import SqlBase, json_value
from streamwright.core.runtime.error_rules import UNCLASSIFIED

__all__ = ["InsightOperations"]

_NOT_APPLIED = ("failed", "in_flight", "pending")


class InsightOperations(SqlBase):
    """Reads for the console's run and job pages (`run_id`: a run's batches; else `since`/`until`: a period's)."""

    _batch_columns = ""                           # the store's batch columns, in its `_batch` order

    def of_run(self, column: str = "metadata") -> str:
        """The condition (two arguments: the run id twice) on a batch the run made or last resumed."""
        return "(%s = ? OR %s = ?)" % (self._dialect.json_text(column, "request_id"),
                                       self._dialect.json_text(column, "resumed_by"))

    def _chosen(self, job_name: str, run_id: str | None, since: Any, until: Any) -> tuple[str, tuple[Any, ...]]:
        """(condition on sw_jobs, its arguments): the job's batches of the run, or made in [since, until)."""
        where, args = ["job_name = ?"], [job_name]
        if run_id is not None:
            where.append(self.of_run())
            args.extend((run_id, run_id))
        for operator, value in ((">=", since), ("<", until)):
            if value is not None:
                where.append("created_at %s ?" % operator)
                args.append(self._dialect.timestamp_parameter(value))
        return " AND ".join(where), tuple(args)

    def _in_chosen(self, job_name, run_id, since, until):
        """(condition on a table keyed by job_name and job_id, its arguments): rows of the chosen batches."""
        where, args = self._chosen(job_name, run_id, since, until)
        return "job_name = ? AND job_id IN (SELECT job_id FROM {sw_jobs} WHERE %s)" % where, (job_name, *args)

    def insight_batches(self, job_name: str, *, run_id: str | None = None, since: Any = None, until: Any = None,
                        status: str | None = None, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        """The chosen batches (in one status), newest first, a page of `limit` after `offset`."""
        where, args = self._chosen(job_name, run_id, since, until)
        if status is not None:
            where += " AND status = ?"
            args += (status,)
        rows = self._run(lambda conn: self._x(
            conn, "SELECT job_name, " + self._batch_columns + " FROM {sw_jobs} WHERE " + where +
                  " ORDER BY created_at DESC, sequence DESC LIMIT %d OFFSET %d" % (int(limit), int(offset)),
            args).fetchall())
        return [dict(self._batch(row[1:]), job_name=row[0]) for row in rows]

    def insight_counts(self, job_name: str, *, run_id: str | None = None, since: Any = None,
                       until: Any = None) -> dict[str, Any]:
        """The chosen batches: {statuses: {status: batches}, rows_written: rows they wrote (tables and files)}."""
        where, args = self._chosen(job_name, run_id, since, until)
        rows = self._run(lambda conn: self._x(
            conn, "SELECT status, COUNT(*), SUM(rows_written) FROM {sw_jobs} WHERE " + where + " GROUP BY status",
            args).fetchall())
        return {"statuses": {status: int(count) for status, count, _ in rows},
                "rows_written": sum(int(written or 0) for _, _, written in rows)}

    def insight_receipts(self, job_name: str, *, run_id: str | None = None, since: Any = None,
                         until: Any = None) -> dict[str, dict[str, int]]:
        """{output: {rows, files, batches}} of the chosen batches' receipts (table and file outputs)."""
        where, args = self._in_chosen(job_name, run_id, since, until)
        found: dict[str, dict[str, int]] = {}
        for output, details in self._run(lambda conn: self._x(
                conn, "SELECT target, details FROM {sw_receipts} WHERE " + where, args).fetchall()):
            receipt = json_value(details) or {}
            entry = found.setdefault(output, {"rows": 0, "files": 0, "batches": 0})
            entry["rows"] += int(receipt.get("rows") or 0)
            entry["files"] += len(receipt.get("files") or ())
            entry["batches"] += 1
        return found

    def insight_outbox(self, job_name: str, *, run_id: str | None = None, since: Any = None,
                       until: Any = None) -> dict[str, dict[str, int]]:
        """{output: {status: rows}} of the chosen batches' outbox (apply rows and events)."""
        where, args = self._in_chosen(job_name, run_id, since, until)
        found: dict[str, dict[str, int]] = {}
        for output, status, count in self._run(lambda conn: self._x(
                conn, "SELECT target, status, COUNT(*) FROM {sw_events} WHERE " + where + " GROUP BY target, status",
                args).fetchall()):
            found.setdefault(output, {})[status] = int(count)
        return found

    def insight_rows(self, job_name: str, *, run_id: str | None = None, since: Any = None, until: Any = None,
                     statuses: Sequence[str] = _NOT_APPLIED, limit: int = 500) -> list[dict[str, Any]]:
        """
        The chosen batches' outbox rows of `statuses` (default: not applied), without payloads or results: job id,
        output, row, status, attempts, error, and a rejected row's tag and then (its error rules').
        """
        where, args = self._in_chosen(job_name, run_id, since, until)
        tag, then = self._dialect.json_text("result", "tag"), self._dialect.json_text("result", "then")
        rows = self._run(lambda conn: self._x(
            conn, "SELECT job_id, target, sequence, status, attempts, error_code, error_message, %s, %s FROM "
                  "{sw_events} WHERE %s AND status IN (%s) ORDER BY job_id, target, sequence LIMIT %d" % (
                      tag, then, where, self._marks(statuses), int(limit)), (*args, *statuses)).fetchall())
        return [{"job_id": row[0], "output": row[1], "row": int(row[2]) + 1, "status": row[3],
                 "attempts": int(row[4] or 0), "error_code": row[5], "error_message": row[6], "tag": row[7],
                 "then": row[8]} for row in rows]

    def insight_errors(self, job_name: str, *, run_id: str | None = None, since: Any = None, until: Any = None,
                       limit: int = 50) -> list[dict[str, Any]]:
        """
        The chosen batches' rejected rows (failed; skipped ones left out) grouped by output, tag, then and error code,
        the most first: rows, a message and a batch with it.
        """
        where, args = self._in_chosen(job_name, run_id, since, until)
        tag, then = self._dialect.json_text("result", "tag"), self._dialect.json_text("result", "then")
        rows = self._run(lambda conn: self._x(
            conn, "SELECT target, %s, %s, error_code, COUNT(*), MAX(error_message), MAX(job_id) FROM {sw_events} "
                  "WHERE %s AND status = 'failed' AND COALESCE(error_code, '') <> 'UNKNOWN_OUTCOME' "
                  "GROUP BY target, %s, %s, error_code" % (tag, then, where, tag, then), args).fetchall())
        found = [{"output": row[0], "tag": row[1] or UNCLASSIFIED, "then": row[2] or "continue",
                  "error_code": row[3], "rows": int(row[4]), "error_message": row[5], "job_id": row[6]}
                 for row in rows]
        found.sort(key=lambda entry: (-entry["rows"], entry["output"], str(entry["error_code"])))
        return found[:limit]

    def insight_held(self, job_name: str, *, run_id: str | None = None, since: Any = None, until: Any = None,
                     limit: int = 5) -> list[str]:
        """The chosen batches with rows whose outcome is unknown (in flight), the first `limit` job ids."""
        where, args = self._in_chosen(job_name, run_id, since, until)
        rows = self._run(lambda conn: self._x(
            conn, "SELECT DISTINCT job_id FROM {sw_events} WHERE " + where + " AND status = 'in_flight' "
                  "ORDER BY job_id LIMIT %d" % int(limit), args).fetchall())
        return [row[0] for row in rows]

    def job_totals(self, *, since: Any = None, until: Any = None) -> dict[str, dict[str, Any]]:
        """
        Every job's batches made in [since, until) (aware datetimes): {job: {rows_written, outbox: {status: rows}}},
        the rows they wrote to tables and files and their outbox rows (apply rows and events) by status.
        """
        where, args = [], []
        for operator, value in ((">=", since), ("<", until)):
            if value is not None:
                where.append("j.created_at %s ?" % operator)
                args.append(self._dialect.timestamp_parameter(value))
        chosen = "WHERE %s " % " AND ".join(where) if where else ""

        def read(conn):
            written = self._x(conn, "SELECT j.job_name, SUM(j.rows_written) FROM {sw_jobs} j %sGROUP BY j.job_name"
                              % chosen, args).fetchall()
            outbox = self._x(conn, "SELECT e.job_name, e.status, COUNT(*) FROM {sw_events} e JOIN {sw_jobs} j ON "
                                   "j.job_name = e.job_name AND j.job_id = e.job_id %sGROUP BY e.job_name, e.status"
                             % chosen, args).fetchall()
            return written, outbox

        written, outbox = self._run(read)
        found: dict[str, dict[str, Any]] = {job: {"rows_written": int(rows or 0), "outbox": {}}
                                            for job, rows in written}
        for job, status, count in outbox:
            found.setdefault(job, {"rows_written": 0, "outbox": {}})["outbox"][status] = int(count)
        return found
