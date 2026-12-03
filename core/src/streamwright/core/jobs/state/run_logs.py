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
Where each run of a job wrote its log file (sw_run_logs, --log-dir): recorded when the run opens its state store
(status writing) and again when it ends (complete, cut or failed, with its sizes, counts and gzip blocks). Read by
`state runs` and the console. `state purge` deletes the rows; the files go with the log directory's retention.
"""

from collections.abc import Mapping, Sequence
from typing import Any

from streamwright.core.jobs.state.sql import json_text, json_value

__all__ = ["RUN_LOG_STATUSES", "RunLogOperations"]

RUN_LOG_STATUSES = ("writing", "complete", "cut", "failed")
_COLUMNS = ("job_name", "run_id", "host", "path", "status", "bytes", "stored_bytes", "line_count", "error_count",
            "warning_count", "blocks", "started_at", "finished_at")
_LIGHT = tuple(column for column in _COLUMNS if column != "blocks")
_MAX_IDS = 500                                    # run ids per statement


class RunLogOperations:
    """The run log operations of SqlStateStore."""

    def _run_log_row(self, row: Any, columns: Sequence[str] = _COLUMNS) -> dict[str, Any]:
        found = dict(zip(columns, row, strict=True))
        if found.get("blocks") is not None:
            found["blocks"] = json_value(found["blocks"])
        for column in ("started_at", "finished_at"):
            found[column] = self._dialect.read_timestamp(found[column])
        return found

    def record_run_log(self, job_name: str, run_id: str, log: Mapping[str, Any]) -> None:
        """
        Records where a run's log file is. `log`: path (as the host that wrote it names it), status
        (RUN_LOG_STATUSES) and started_at (an aware datetime); host, bytes, stored_bytes, line_count, error_count,
        warning_count, blocks ([[byte offset, first line], ...]) and finished_at when known. Recording it again
        replaces it.
        """
        if log["status"] not in RUN_LOG_STATUSES:
            raise ValueError("unknown run log status %r (%s)" % (log["status"], ", ".join(RUN_LOG_STATUSES)))
        blocks, finished = log.get("blocks"), log.get("finished_at")
        values = (job_name, run_id, log.get("host"), log["path"], log["status"], log.get("bytes"),
                  log.get("stored_bytes"), log.get("line_count"), log.get("error_count"), log.get("warning_count"),
                  None if blocks is None else json_text([list(block) for block in blocks]),
                  self._dialect.timestamp_parameter(log["started_at"]),
                  None if finished is None else self._dialect.timestamp_parameter(finished))
        marks = ", ".join("{json}" if column == "blocks" else "?" for column in _COLUMNS)
        self._run(lambda conn: self._x(conn, "INSERT INTO {sw_run_logs} (%s, created_at) VALUES (%s, {now}) %s" % (
            ", ".join(_COLUMNS), marks, self._dialect.conflict_update(("job_name", "run_id"), _COLUMNS[2:])), values))

    def get_run_log(self, job_name: str | None, run_id: str) -> dict[str, Any] | None:
        """
        Where a run's log is (record_run_log's fields; times as ISO-8601 UTC text), or None. Without `job_name`, the run
        id's only one (ValueError when several jobs have it).
        """
        where, args = ("WHERE run_id = ? ", (run_id,)) if job_name is None else (
            "WHERE job_name = ? AND run_id = ? ", (job_name, run_id))
        rows = self._run(lambda conn: self._x(conn, "SELECT %s FROM {sw_run_logs} %sLIMIT 2" % (
            ", ".join(_COLUMNS), where), args).fetchall())
        if len(rows) > 1:
            raise ValueError("run id %s is in several jobs (%s): give the job" % (
                run_id, ", ".join(sorted(row[0] for row in rows))))
        return self._run_log_row(rows[0]) if rows else None

    def list_run_logs(self, run_ids: Sequence[str]) -> list[dict[str, Any]]:
        """The logs of these runs (of any job; those that have one), without their blocks: for a list of runs."""
        found, ids = [], list(dict.fromkeys(run_ids))
        for start in range(0, len(ids), _MAX_IDS):
            chunk = tuple(ids[start:start + _MAX_IDS])
            rows = self._run(lambda conn, chunk=chunk: self._x(conn, "SELECT %s FROM {sw_run_logs} WHERE run_id IN "
                                                                     "(%s)" % (", ".join(_LIGHT),
                                                                               ", ".join("?" for _ in chunk)),
                                                               chunk).fetchall())
            found.extend(self._run_log_row(row, _LIGHT) for row in rows)
        return found
