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
The run history of a state store: sw_runs, one row per run of a job, written when it ends, with its outcome and the
failures no batch holds (a run, or a fan-out pass, that failed before it had a batch); sw_run_failures, what failed in
it (its passes and outer items, with their errors). Read by `state runs` and the console.
"""

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any

from streamwright.core.jobs.state.conditions import RUN_FIELDS, condition_sql

__all__ = ["MAX_RUN_FAILURES", "RUN_SORTS", "RunOperations"]

MAX_RUN_FAILURES = 200
# the orders a list of runs takes: its column (the run id breaks ties)
RUN_SORTS = MappingProxyType({"started": "started_at", "job": "job_name", "status": "status",
                              "duration": "duration_ms"})
_COLUMNS = ("job_name", "run_id", "status", "started_at", "finished_at", "duration_ms", "batches", "passes",
            "failed_passes", "unbatched_failures", "error_message", "owner_id")
_SELECT = "SELECT %s FROM {sw_runs} " % ", ".join(_COLUMNS)


class RunOperations:
    """The run history operations of SqlStateStore."""

    def _run_row(self, row: Any) -> dict[str, Any]:
        found = dict(zip(_COLUMNS, row, strict=True))
        for column in ("started_at", "finished_at"):
            found[column] = self._dialect.read_timestamp(found[column])
        return found

    def record_run(self, job_name: str, run_id: str, outcome: Mapping[str, Any]) -> None:
        """
        Records a run that ended. `outcome`: started_at and finished_at (aware datetimes), status, and optionally
        batches, passes, failed_passes, unbatched_failures, error (redacted), owner_id and failures ([{item, job_ids,
        error, status (failed, the default, or busy)}], the first MAX_RUN_FAILURES kept). Recording it again replaces
        it.
        """
        started, finished = outcome["started_at"], outcome["finished_at"]
        values = (job_name, run_id, outcome["status"], self._dialect.timestamp_parameter(started),
                  self._dialect.timestamp_parameter(finished),
                  max(0, round((finished - started).total_seconds() * 1000)), int(outcome.get("batches") or 0),
                  outcome.get("passes"), outcome.get("failed_passes"), int(outcome.get("unbatched_failures") or 0),
                  outcome.get("error"), outcome.get("owner_id"))
        failures = [(job_name, run_id, ordinal, str(failure["item"]), ",".join(failure.get("job_ids") or ()) or None,
                     failure.get("error"), failure.get("status") or "failed")
                    for ordinal, failure in enumerate(list(outcome.get("failures") or ())[:MAX_RUN_FAILURES])]

        def work(conn):
            self._x(conn, "INSERT INTO {sw_runs} (%s, created_at) VALUES (%s, {now}) %s" % (
                ", ".join(_COLUMNS), ", ".join("?" for _ in _COLUMNS),
                self._dialect.conflict_update(("job_name", "run_id"), _COLUMNS[2:])), values)
            self._x(conn, "DELETE FROM {sw_run_failures} WHERE job_name = ? AND run_id = ?", (job_name, run_id))
            for failure in failures:
                self._x(conn, "INSERT INTO {sw_run_failures} (job_name, run_id, ordinal, item, job_ids, "
                              "error_message, status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, {now})", failure)

        self._run(work)

    def _run_filters(self, job_name, statuses, since, until, text=None, *, conditions=()):
        where, args = condition_sql(conditions, RUN_FIELDS)
        if job_name is not None:
            where.append("job_name = ?")
            args.append(job_name)
        if text:                                   # part of the job's name, any case (! escapes LIKE's wildcards)
            where.append("LOWER(job_name) LIKE ? ESCAPE '!'")
            args.append("%%%s%%" % "".join("!" + c if c in "!%_" else c for c in text.lower()))
        if statuses:
            where.append("status IN (%s)" % ", ".join("?" for _ in statuses))
            args.extend(statuses)
        for column, operator, value in (("started_at", ">=", since), ("started_at", "<", until)):
            if value is not None:
                where.append("%s %s ?" % (column, operator))
                args.append(self._dialect.timestamp_parameter(value))
        return ("WHERE %s " % " AND ".join(where) if where else ""), tuple(args)

    def list_runs(self, job_name: str | None = None, *, statuses: Sequence[str] = (), since: Any = None,
                  until: Any = None, text: str | None = None, sort: str = "started", descending: bool = True,
                  limit: int = 50, offset: int = 0, conditions: Sequence[Any] = ()) -> list[dict[str, Any]]:
        """
        The runs (of one job, or of jobs whose name holds `text`; in these statuses; started in [since, until), aware
        datetimes; meeting `conditions` on RUN_FIELDS), by `sort` (RUN_SORTS; newest first by default), a page of
        `limit` after `offset`.
        """
        where, args = self._run_filters(job_name, statuses, since, until, text, conditions=conditions)
        direction = "DESC" if descending else "ASC"
        rows = self._run(lambda conn: self._x(conn, _SELECT + where + "ORDER BY %s %s, run_id %s LIMIT %d OFFSET %d" % (
            RUN_SORTS[sort], direction, direction, int(limit), int(offset)), args).fetchall())
        return [self._run_row(row) for row in rows]

    def count_runs(self, job_name: str | None = None, *, statuses: Sequence[str] = (), since: Any = None,
                   until: Any = None, text: str | None = None, conditions: Sequence[Any] = ()) -> int:
        """How many runs list_runs finds with these filters."""
        where, args = self._run_filters(job_name, statuses, since, until, text, conditions=conditions)
        return int(self._run(lambda conn: self._x(conn, "SELECT COUNT(*) FROM {sw_runs} " + where, args).fetchone()[0]))

    def get_run(self, job_name: str | None, run_id: str) -> dict[str, Any] | None:
        """
        A run with its `failures` ([{item, job_ids, error_message, status}] in order); None when there is none. Without
        `job_name`, the run id's only run (ValueError when several jobs have it).
        """
        def read(conn):
            where, args = ("WHERE run_id = ? ", (run_id,)) if job_name is None else (
                "WHERE job_name = ? AND run_id = ? ", (job_name, run_id))
            found = self._x(conn, _SELECT + where + "LIMIT 2", args).fetchall()
            if len(found) != 1:
                return found, []
            failures = self._x(conn, "SELECT item, job_ids, error_message, status FROM {sw_run_failures} WHERE "
                                     "job_name = ? AND run_id = ? ORDER BY ordinal", (found[0][0], run_id)).fetchall()
            return found, failures

        found, failures = self._run(read)
        if len(found) > 1:
            raise ValueError("run id %s is in several jobs (%s): give the job" % (
                run_id, ", ".join(sorted(row[0] for row in found))))
        if not found:
            return None
        return dict(self._run_row(found[0]), failures=[
            {"item": item, "job_ids": job_ids.split(",") if job_ids else [], "error_message": error,
             "status": status} for item, job_ids, error, status in failures])

    def run_stats(self, job_name: str, *, since: Any = None, until: Any = None,
                  limit: int = 10000) -> dict[str, Any]:
        """
        A job's runs started in [since, until): {statuses: {status: runs}, durations: the newest `limit` runs'
        durations (ms), shortest first} (for a median and a p95).
        """
        where, args = self._run_filters(job_name, (), since, until)

        def read(conn):
            counts = self._x(conn, "SELECT status, COUNT(*) FROM {sw_runs} %sGROUP BY status" % where, args).fetchall()
            durations = self._x(conn, "SELECT duration_ms FROM {sw_runs} %sORDER BY started_at DESC LIMIT %d" % (
                where, int(limit)), args).fetchall()
            return counts, durations

        counts, durations = self._run(read)
        return {"statuses": {status: int(count) for status, count in counts},
                "durations": sorted(int(row[0] or 0) for row in durations)}

    def run_counts(self, *, since: Any = None, until: Any = None) -> dict[str, dict[str, int]]:
        """{job: {status: runs}} of every job's runs started in [since, until) (aware datetimes)."""
        where, args = self._run_filters(None, (), since, until)
        rows = self._run(lambda conn: self._x(
            conn, "SELECT job_name, status, COUNT(*) FROM {sw_runs} %sGROUP BY job_name, status" % where,
            args).fetchall())
        found: dict[str, dict[str, int]] = {}
        for job_name, status, count in rows:
            found.setdefault(job_name, {})[status] = int(count)
        return found

    def latest_runs(self) -> list[dict[str, Any]]:
        """Each job's latest run."""
        rows = self._run(lambda conn: self._x(conn, _SELECT.replace("FROM {sw_runs} ", "FROM {sw_runs} r ") +
                                              "WHERE started_at = (SELECT MAX(l.started_at) FROM {sw_runs} l WHERE "
                                              "l.job_name = r.job_name) ORDER BY job_name").fetchall())
        return [self._run_row(row) for row in rows]

    def purge_runs(self, job_name: str, older_than: Any) -> int:
        """
        Deletes a job's runs that ended before `older_than` (an aware datetime), their failures, their
        acknowledgements and where their logs are (sw_run_logs: also a run that died, by its start); how many runs.
        """
        cutoff = self._dialect.timestamp_parameter(older_than)

        def work(conn):
            for table, column in (("sw_job_acks", "target"), ("sw_run_failures", "run_id")):
                self._x(conn, "DELETE FROM {%s} WHERE job_name = ? AND %s IN (SELECT run_id FROM {sw_runs} WHERE "
                              "job_name = ? AND finished_at < ?)" % (table, column), (job_name, job_name, cutoff))
            self._x(conn, "DELETE FROM {sw_run_logs} WHERE job_name = ? AND COALESCE(finished_at, started_at) < ?",
                    (job_name, cutoff))
            return self._x(conn, "DELETE FROM {sw_runs} WHERE job_name = ? AND finished_at < ?",
                           (job_name, cutoff)).rowcount

        return self._run(work)
