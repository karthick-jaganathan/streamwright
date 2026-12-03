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
Acknowledgements (sw_job_acks, `streamwright state ack`): an operator saw a problem - a failed, held, interrupted or
rejected batch, or a failed run - and wants no reminder of it. An acknowledgement records the problem it saw (its
`kind`) and changes nothing else: the batch or run keeps its status, its job key and its retries. The console lists an
item whose problem is still the one acknowledged under Acknowledged instead of Needs attention; another problem, a new
batch or a new run shows again. A retry, resend or skip of the batch drops its acknowledgement in the same
transaction (store and events), and purging the batch or run deletes it.
"""

from collections.abc import Mapping, Sequence
from typing import Any

from streamwright.core.jobs.state.sql import SqlBase

__all__ = ["ACK_KINDS", "BATCH_PROBLEMS", "MAX_NOTE", "UNDER_WAY", "AckOperations", "problem_of"]

BATCH_PROBLEMS = ("failed", "held", "interrupted", "rejected")
ACK_KINDS = (*BATCH_PROBLEMS, "run")
UNDER_WAY = ("received", "processing", "committed", "acked")
MAX_NOTE = 500
_COLUMNS = ("job_name", "target", "kind", "scope", "note", "acked_by", "acked_at")


def problem_of(status: str, in_flight: int = 0, rejected: int = 0) -> str | None:
    """
    The problem of a batch no run works on now (the console's health of its scope, when it is the newest): held (rows
    in flight, whose outcome is unknown; not abandoned), failed (failed or abandoned), interrupted (stopped while under
    way: the next run resumes it), rejected (rows the destination rejected, let through), or None.
    """
    if in_flight and status != "abandoned":
        return "held"
    if status in ("failed", "abandoned"):
        return "failed"
    if status in UNDER_WAY:
        return "interrupted"
    return "rejected" if rejected else None


class AckOperations(SqlBase):
    """The acknowledgement operations of SqlStateStore."""

    def _ack_row(self, row: Sequence[Any]) -> dict[str, Any]:
        found = dict(zip(_COLUMNS, row, strict=True))
        found["acked_at"] = self._dialect.read_timestamp(found["acked_at"])
        return found

    def _acks_in(self, conn: Any, job_name: str, targets: Sequence[str]) -> list[dict[str, Any]]:
        found = []
        for chunk in self._chunks(list(dict.fromkeys(targets)), 1, fixed=1):
            found.extend(self._x(conn, "SELECT %s FROM {sw_job_acks} WHERE job_name = ? AND target IN (%s)" % (
                ", ".join(_COLUMNS), self._marks(chunk)), (job_name, *chunk)).fetchall())
        return [self._ack_row(row) for row in found]

    def ack(self, job_name: str, items: Sequence[tuple[str, str, str]], *, note: str | None, acked_by: str) -> int:
        """
        Acknowledges the job's `items` - (target, kind, scope): a batch's job id or a run's id, the problem seen
        (ACK_KINDS), the batch's scope - in one transaction; one acknowledged before gets this kind, note, who and when.
        How many were not acknowledged before.
        """
        for _, kind, _ in items:
            if kind not in ACK_KINDS:
                raise ValueError("ack kind %r: one of %s" % (kind, ", ".join(ACK_KINDS)))
        upsert = ("INSERT INTO {sw_job_acks} (%s) VALUES (?, ?, ?, ?, ?, ?, {now}) %s" % (
            ", ".join(_COLUMNS), self._dialect.conflict_update(("job_name", "target"), _COLUMNS[2:])))

        def work(conn):
            known = {ack["target"] for ack in self._acks_in(conn, job_name, [target for target, _, _ in items])}
            for target, kind, scope in items:
                self._x(conn, upsert, (job_name, target, kind, scope or "", note, acked_by))
            return len({target for target, _, _ in items} - known)

        return self._run(work)

    def unack(self, job_name: str, targets: Sequence[str] | None = None) -> int:
        """Deletes the job's acknowledgements of `targets` (None: all of them); how many there were."""
        def work(conn):
            if targets is None:
                count = self._x(conn, "SELECT COUNT(*) FROM {sw_job_acks} WHERE job_name = ?", (job_name,)).fetchone()
                self._x(conn, "DELETE FROM {sw_job_acks} WHERE job_name = ?", (job_name,))
                return int(count[0] or 0)
            found = [ack["target"] for ack in self._acks_in(conn, job_name, targets)]
            for chunk in self._chunks(found, 1, fixed=1):
                self._x(conn, "DELETE FROM {sw_job_acks} WHERE job_name = ? AND target IN (%s)" % self._marks(chunk),
                        (job_name, *chunk))
            return len(found)

        return self._run(work)

    def acks_of(self, targets: Mapping[str, Sequence[str]]) -> dict[tuple[str, str], dict[str, Any]]:
        """{(job, target): its acknowledgement} of the `targets` ({job: [job ids or run ids]}) acknowledged."""
        def read(conn):
            return [ack for job_name, wanted in targets.items() if wanted
                    for ack in self._acks_in(conn, job_name, wanted)]

        return {(ack["job_name"], ack["target"]): ack for ack in self._run(read)} if targets else {}

    def list_acks(self, job_name: str | None = None, *, limit: int | None = None) -> list[dict[str, Any]]:
        """The acknowledgements (of one job; the newest `limit`, or all), newest first: job, target, kind, scope, note,
        who, when."""
        where, args = ("WHERE job_name = ? ", (job_name,)) if job_name is not None else ("", ())
        rows = self._run(lambda conn: self._x(
            conn, "SELECT %s FROM {sw_job_acks} %sORDER BY acked_at DESC, job_name, target%s" % (
                ", ".join(_COLUMNS), where, "" if limit is None else " LIMIT %d" % int(limit)), args).fetchall())
        return [self._ack_row(row) for row in rows]

    def batch_problem(self, job_name: str, batch_id: str, status: str) -> str | None:
        """problem_of a batch in `status`: its rows in flight and its rejected rows (neither skipped nor ignored)."""
        def read(conn):
            in_flight = self._x(conn, "SELECT COUNT(*) FROM {sw_events} WHERE job_name = ? AND job_id = ? AND "
                                      "status = 'in_flight'", (job_name, batch_id)).fetchone()[0]
            rejected = self._x(conn, "SELECT COUNT(*) FROM {sw_events} WHERE job_name = ? AND job_id = ? AND "
                                     "status = 'failed' AND COALESCE(error_code, '') <> 'UNKNOWN_OUTCOME' AND "
                                     "COALESCE(%s, '') <> 'ignore'" % self._dialect.json_text("result", "then"),
                               (job_name, batch_id)).fetchone()[0]
            return int(in_flight or 0), int(rejected or 0)

        in_flight, rejected = self._run(read)
        return problem_of(status, in_flight, rejected)
