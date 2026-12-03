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
"""Apply outputs: rows applied as a connector's operations, chunked, written ahead, recovered (plan §2)."""

import json
import logging
import sqlite3
from types import MappingProxyType

import duckdb
import pytest
import yaml

from streamwright.core.cli import main as cli_main
from streamwright.core.jobs.duckdb.engine import run_job
from streamwright.core.jobs.duckdb.plugin import JOB_ENGINE
from streamwright.core.jobs.duckdb.results import describe_output
from streamwright.core.jobs.state import open_sqlite
from streamwright.core.net import policies
from streamwright.core.runtime import components
from streamwright.core.runtime.logs.context import stamp
from streamwright.core.sdk.apply import RowResult
from streamwright.core.sdk.contract import ConnectorDefinition, Field, Operation, OperationKind
from streamwright.core.sdk.engines.source import ConnectorError
from streamwright.core.serve.config import JobEntry
from streamwright.core.serve.rules import served_job


class Ledger:
    """The fake vendor: what each call received, and how the next calls behave."""

    def __init__(self):
        self.calls = []                 # (operation, arguments, rows)
        self.crash_on_call = None       # the call number that raises before returning (the run stops mid-call)
        self.reject_call = None         # the call number the vendor rejects as a whole
        self.transient_calls = 0        # the first calls time out (transient, outcome unknown)
        self.accept_all = False         # the vendor no longer rejects the rows marked `reject`

    def apply(self, operation, arguments, rows):
        self.calls.append((operation.name, dict(arguments), [dict(row) for row in rows]))
        if self.crash_on_call == len(self.calls):
            raise RuntimeError("connection reset")
        if self.reject_call == len(self.calls):
            raise ConnectorError("ledger: PERMISSION_DENIED", code="PERMISSION_DENIED")
        if len(self.calls) <= self.transient_calls:
            raise ConnectorError("ledger: DEADLINE_EXCEEDED", code="DEADLINE_EXCEEDED", retryable=True, retry_after=0)
        return [RowResult.failed(row.get("code") or "REJECTED", "rejected %s" % row["key"],
                                 {"reason": row["reason"]} if row.get("reason") else None)
                if row.get("reject") and not self.accept_all else RowResult.applied({"id": "e-%s" % row["key"]})
                for row in rows]


class LedgerSession:
    def __init__(self, ledger):
        self.ledger = ledger

    def read(self, operation, arguments, context):
        return iter(())

    def apply(self, operation, arguments, rows, context):
        return context.call(self.ledger.apply, operation, arguments, rows)

    def close(self):
        pass


class LedgerAdapter:
    ledger = None

    def open(self, connection, context):
        assert connection["token"] == "tok-1"
        return LedgerSession(LedgerAdapter.ledger)


LEDGER_API = ConnectorDefinition(
    name="ledger_api", title="Ledger API", family="test",
    connection=(Field("token", "string", required=True, secret=True),),
    operations=(
        Operation(service="entries", method="mutate", kind=OperationKind.APPLY, idempotent=False, max_chunk=2,
                  actions=("create", "update", "remove"), destructive_actions=("remove",),
                  arguments=(Field("account", "string", required=True),)),
        Operation(service="conversions", method="upload", kind=OperationKind.APPLY, max_chunk=3,
                  actions=("upload",)),
        Operation(service="entries", method="list"),
        Operation(service="entries", method="search", arguments=(Field("query", "string", required=True),)),
    ),
    adapters={"source": __name__ + ":LedgerAdapter"},
    error_fields=("reason",))


@pytest.fixture
def ledger():
    LedgerAdapter.ledger = Ledger()
    components.register(LEDGER_API)
    yield LedgerAdapter.ledger
    components.unregister("ledger_api")
    LedgerAdapter.ledger = None


def _job(tmp_path, rows_sql, *, call=None, apply=None, **output):
    return {
        "kind": "DuckDBJob", "name": "ledger_sync",
        "spec": {"config": {"account": {"type": "string", "default": "acc-1"}},
                 "secrets": {"token": {"type": "string", "required": True}}},
        "connections": {"ledger": {"provider": "ledger_api", "token": "{{ secrets.token }}"}},
        "steps": [{"name": "entries", "sql": rows_sql}],
        "outputs": [{"name": "push", "connection": "ledger", "step": "entries",
                     "operation": {"service": "entries", "method": "mutate",
                                   "arguments": {"account": "{{ config.account }}"},
                                   **(call or {})},
                     **({"apply": apply} if apply else {}), **output}],
        "runtime": {"state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True}},
    }


FIVE = "SELECT k AS key, 'n' || k AS name FROM range(5) t(k) ORDER BY k"


def _state(tmp_path, action, *args):
    """`streamwright state ACTION --url ... ARGS` on the job's state database."""
    return cli_main(["state", action, "--url", "sqlite:///%s" % (tmp_path / "state.db"), *args])


def _outbox(tmp_path):
    with sqlite3.connect(str(tmp_path / "state.db")) as con:
        return [(row[0], row[1], row[2], json.loads(row[3]) if row[3] else None, row[4]) for row in con.execute(
            "SELECT sequence, status, attempts, result, error_code FROM sw_events ORDER BY job_id, sequence")]


def _run(job, **options):
    return run_job(job, secrets={"token": "tok-1"}, **options)


def _codes(job):
    return {(issue.code, issue.path) for issue in JOB_ENGINE.validate_job(job).issues}


def test_an_apply_output_validates_its_operation_keys_and_policies(tmp_path, ledger):
    assert JOB_ENGINE.validate_job(_job(tmp_path, FIVE, apply={"chunk_size": 2, "on_row_error": "continue"})).valid
    assert ("bad-value", "outputs[0]") in _codes(_job(tmp_path, FIVE, call={"method": "list"}))  # a read, not an apply
    assert ("bad-value", "outputs[0]") in _codes(_job(tmp_path, FIVE, apply={"chunk_size": 3}))  # over max_chunk
    assert ("unsupported-key", "outputs[0]") in _codes(_job(tmp_path, FIVE, mode="append"))
    assert ("bad-value", "outputs[0].apply.nulls") in _codes(_job(tmp_path, FIVE, apply={"nulls": "ignore"}))
    assert ("bad-call", "outputs[0]") in _codes(_job(tmp_path, FIVE, call={"arguments": {}}))  # account is required
    assert ("unsupported-argument", "outputs[0]") in _codes(_job(tmp_path, FIVE, policy={"timeout": "5s"}))
    flat = _job(tmp_path, FIVE)
    flat["outputs"][0]["chunk_size"] = 2                                      # the flat forms are not the grammar
    assert ("unknown-key", "outputs[0].chunk_size") in _codes(flat)
    both = _job(tmp_path, FIVE)
    both["outputs"][0]["sql"] = "SELECT 1"
    assert ("bad-value", "outputs[0]") in _codes(both)
    limited = {"on_row_error": "continue", "error_threshold": "5%"}
    assert JOB_ENGINE.validate_job(_job(tmp_path, FIVE, apply=limited)).valid
    for bad in ("lots", "150%", -1):
        assert ("bad-value", "outputs[0]") in _codes(_job(tmp_path, FIVE, apply={"on_row_error": "continue",
                                                                                 "error_threshold": bad}))
    idle = JOB_ENGINE.validate_job(_job(tmp_path, FIVE, apply={"error_threshold": 3}))   # under fail it changes nothing
    assert idle.valid and [issue.message for issue in idle.issues if "error_threshold" in issue.message]
    passing = {"error_threshold": 3, "error_rules": [{"tag": "t", "match": {"code": "X"}, "then": "continue"}]}
    assert not JOB_ENGINE.validate_job(_job(tmp_path, FIVE, apply=passing)).issues
    for rule, message in (({"tag": "t", "match": {"subcode": 1}, "then": "ignore"},
                           "match.subcode: not a field of the error (code, message_pattern; the connector's fields: "
                           "reason)"),
                          ({"tag": "t", "match": {"message_pattern": ["ok", "("]}, "then": "ignore"},
                           "'(' is not a regular expression"),
                          ({"tag": "t", "match": {"message_pattern": []}, "then": "ignore"},
                           "is a regular expression or a list of them"),
                          ({"tag": "unclassified", "match": {"code": "X"}, "then": "ignore"}, "tag unclassified is"),
                          ({"tag": "t", "match": {}, "then": "ignore"}, "match is a mapping of at least one key")):
        issues = JOB_ENGINE.validate_job(_job(tmp_path, FIVE, apply={"error_rules": [rule]})).issues
        assert any(message in issue.message for issue in issues), (message, [str(i) for i in issues])
    assert ("bad-value", "outputs[0].apply.error_rules[0].then") in _codes(_job(tmp_path, FIVE, apply={
        "error_rules": [{"tag": "t", "match": {"code": "X"}, "then": "skip"}]}))


def test_rows_are_applied_in_chunks_with_pinned_arguments_and_their_results_are_kept(tmp_path, ledger):
    result = _run(_job(tmp_path, FIVE), config={"account": "acc-9"})
    assert result.exit_code == 0, result.error
    assert [len(rows) for _, _, rows in ledger.calls] == [2, 2, 1]
    assert {arguments["account"] for _, arguments, _ in ledger.calls} == {"acc-9"}
    assert ledger.calls[0][2][0] == {"key": 0, "name": "n0", "op": "create"}
    assert [(status, attempts, result) for _, status, attempts, result, _ in _outbox(tmp_path)] == [
        ("applied", 1, {"id": "e-%d" % key}) for key in range(5)]
    assert result.outputs == {"push": 5}


def test_rejected_rows_and_row_checks_follow_on_row_error_and_nulls(tmp_path, ledger):
    sql = ("SELECT * FROM (VALUES (1, 'a', 'create', false), (2, NULL, 'create', false), (3, 'c', 'remove', false), "
           "(4, 'd', 'create', true), (5, 'e', 'drop', false)) t(key, name, op, reject)")
    failed = _run(_job(tmp_path, sql))
    assert failed.exit_code == 1 and "4 row(s) were rejected" in failed.error
    codes = {sequence: code for sequence, _, _, _, code in _outbox(tmp_path)}
    assert codes == {0: None, 1: "NULL_VALUE", 2: "REMOVE_NOT_ALLOWED", 3: "REJECTED", 4: "INVALID_ACTION"}
    assert [row["key"] for _, _, rows in ledger.calls for row in rows] == [1, 4]          # checked rows never sent

    ledger.calls.clear()
    lenient = _job(tmp_path / "b", sql, apply={"on_row_error": "continue", "nulls": "skip_field", "allow_remove": True})
    (tmp_path / "b").mkdir()
    assert _run(lenient).exit_code == 0
    sent = {row["key"]: row for _, _, rows in ledger.calls for row in rows}
    assert "name" not in sent[2] and sent[3]["op"] == "remove"


def test_rejected_rows_under_on_row_error_fail_fail_the_batch_for_the_failed_job_policy(tmp_path, ledger):
    job = _job(tmp_path, "SELECT 1 AS key, 'a' AS name, true AS reject")
    job["runtime"]["state"]["failed_job_policy"] = "block"
    assert _run(job).exit_code == 1
    assert [b["status"] for b in open_sqlite(str(tmp_path / "state.db")).list_batches("ledger_sync")] == ["failed"]
    blocked = _run(job)
    assert blocked.exit_code == 1 and "row(s) were rejected" in blocked.error
    assert len(ledger.calls) == 1


REJECTING = "SELECT k AS key, 'n' || k AS name, k IN (1, 3) AS reject FROM range(5) t(k) ORDER BY k"


def test_retrying_a_batch_of_rejected_rows_sends_only_its_failed_rows_again(tmp_path, ledger):
    job = _job(tmp_path, REJECTING)
    job["runtime"]["state"].update(failed_job_policy="retry", max_job_attempts=3)
    assert _run(job, job_key="sync-1").exit_code == 1
    again = _run(job, job_key="sync-1")                                    # attempt 2: rejected again, fails again
    assert again.exit_code == 1 and "2 row(s) were rejected" in again.error
    assert [(s, n) for _, s, n, _, _ in _outbox(tmp_path)] == [
        ("applied", 1), ("failed", 2), ("applied", 1), ("failed", 2), ("applied", 1)]
    ledger.accept_all = True
    assert _run(job, job_key="sync-1").exit_code == 0                      # attempt 3: applied
    assert [[row["key"] for row in rows] for _, _, rows in ledger.calls] == [[0, 1], [2, 3], [4], [1, 3], [1, 3]]
    assert [(s, n, code) for _, s, n, _, code in _outbox(tmp_path)] == [
        ("applied", 1, None), ("applied", 3, None), ("applied", 1, None), ("applied", 3, None), ("applied", 1, None)]
    assert [b["status"] for b in open_sqlite(str(tmp_path / "state.db")).list_batches("ledger_sync")] == ["completed"]


def test_rejected_rows_under_continue_pass_up_to_error_threshold_then_fail_the_batch(tmp_path, ledger):
    def run(folder, limit, **state):                         # REJECTING: 2 of 5 rows rejected (40%)
        (tmp_path / folder).mkdir(exist_ok=True)
        job = _job(tmp_path / folder, REJECTING, apply={"on_row_error": "continue", "error_threshold": limit})
        job["runtime"]["state"].update(state)
        return _run(job, job_key="sync-1")

    assert run("count", 2).exit_code == 0 and run("share", "40%").exit_code == 0
    over = run("over", "25%")
    assert over.exit_code == 1 and "2 row(s) were rejected, above error_threshold 25% (of 5 row(s) not ignored)" in (
        over.error)
    assert [b["status"] for b in open_sqlite(str(tmp_path / "over" / "state.db")).list_batches("ledger_sync")] == [
        "failed"]
    assert run("retried", 1, failed_job_policy="retry").exit_code == 1
    ledger.accept_all = True
    assert run("retried", 1, failed_job_policy="retry").exit_code == 0      # the retry sends the rejected rows again
    assert [s for _, s, *_ in _outbox(tmp_path / "retried")] == ["applied"] * 5


# 6 rows: 0 and 5 applied; 1 and 2 rejected as EXPIRED (2 with reason "stale"); 3 as BAD_EMAIL; 4 as OTHER
TAGGED = ("SELECT k AS key, 'n' || k AS name, k BETWEEN 1 AND 4 AS reject, CASE WHEN k IN (1, 2) THEN 'EXPIRED' "
          "WHEN k = 3 THEN 'BAD_EMAIL' WHEN k = 4 THEN 'OTHER' END AS code, CASE WHEN k = 2 THEN 'stale' END AS reason "
          "FROM range(6) t(k) ORDER BY k")
KNOWN = ({"tag": "too_old", "match": {"code": "EXPIRED"}, "then": "ignore"},
         {"tag": "bad_email", "match": {"message_pattern": ["^nothing$", "rejected 3$"]}, "then": "continue"})


def _tagged(folder, log=None, **apply):
    """A job sending TAGGED (its NULL code and reason columns left out of the rows); error_rules: a copy of a list."""
    if "error_rules" in apply:
        apply["error_rules"] = [dict(rule) for rule in apply["error_rules"]]
    return _job(folder, TAGGED, apply=dict(apply, nulls="skip_field"), **({"log": log} if log else {}))


def _tags(folder):
    return [(result or {}).get("tag") and (result["tag"], result["then"]) for _, _, _, result, _ in _outbox(folder)]


def test_error_rules_tag_rejected_rows_and_a_known_error_never_fails_the_batch(tmp_path, ledger):
    result = _run(_tagged(tmp_path, error_rules=KNOWN))                              # on_row_error: fail
    assert result.exit_code == 1 and "1 row(s) were rejected (no error rule matched them, on_row_error: fail)" in (
        result.error)                                                                # only row 4 fails it
    assert len(ledger.calls) == 3                                                    # every row was sent first
    assert _tags(tmp_path) == [None, ("too_old", "ignore"), ("too_old", "ignore"), ("bad_email", "continue"),
                               ("unclassified", "fail"), None]
    assert _outbox(tmp_path)[2][3]["error"] == {"reason": "stale"}                   # the vendor error's fields
    (tmp_path / "b").mkdir()
    known = [*KNOWN, {"tag": "other", "match": {"code": "OTHER", "reason": None}, "then": "ignore"}]
    assert not JOB_ENGINE.validate_job(_tagged(tmp_path / "b", error_rules=known)).valid
    known[-1]["match"] = {"code": "OTHER"}
    assert _run(_tagged(tmp_path / "b", error_rules=known)).exit_code == 0


def test_error_threshold_counts_the_rows_let_through_out_of_the_rows_not_ignored(tmp_path, ledger):
    # let through: rows 3 and 4 (2); ignored: rows 1 and 2; so 2 of 4 = 50%, where 2 of 6 would be 33%
    apply = {"on_row_error": "continue", "error_threshold": "40%", "error_rules": KNOWN}
    result = _run(_tagged(tmp_path, **apply))
    assert result.exit_code == 1 and "2 row(s) were rejected, above error_threshold 40% (of 4 row(s) not ignored)" in (
        result.error)
    (tmp_path / "b").mkdir()
    assert _run(_tagged(tmp_path / "b", **dict(apply, error_threshold="50%"))).exit_code == 0


def test_an_error_rule_that_fails_stops_the_output_at_once_and_a_retry_sends_the_rest(tmp_path, ledger):
    rules = [{"tag": "stale", "match": {"reason": "stale"}, "then": "fail"}]
    job = _tagged(tmp_path, on_row_error="continue", error_rules=rules)
    job["runtime"]["state"]["failed_job_policy"] = "retry"
    result = _run(job, job_key="sync-1")
    assert result.exit_code == 1 and "error rule stale (then: fail): EXPIRED: rejected 2" in result.error
    assert "2 row(s) not sent stay pending" in result.error
    assert [len(rows) for _, _, rows in ledger.calls] == [2, 2]                    # rows 0-3; rows 4 and 5 never sent
    assert [status for _, status, *_ in _outbox(tmp_path)] == ["applied", "failed", "failed", "failed", "pending",
                                                               "pending"]
    ledger.accept_all = True
    calls = len(ledger.calls)
    assert _run(job, job_key="sync-1").exit_code == 0          # the rejected rows (none ignored) and the pending ones
    assert [row["key"] for _, _, rows in ledger.calls[calls:] for row in rows] == [1, 2, 3, 4, 5]
    assert [status for _, status, *_ in _outbox(tmp_path)] == ["applied"] * 6


def test_a_retry_never_sends_an_ignored_row_again_and_an_abandoned_batch_sends_nothing(tmp_path, ledger):
    job = _tagged(tmp_path, error_rules=KNOWN)
    job["runtime"]["state"]["failed_job_policy"] = "retry"
    assert _run(job, job_key="sync-1").exit_code == 1                              # row 4 fails the batch
    ledger.accept_all = True
    assert _run(job, job_key="sync-1").exit_code == 0
    assert [row["key"] for row in ledger.calls[-1][2]] == [3, 4]                   # not 1 and 2: known, ignored
    (tmp_path / "b").mkdir()
    ledger.accept_all = False
    stop = _tagged(tmp_path / "b", error_rules=[{"tag": "x", "match": {"code": "EXPIRED"}, "then": "fail"}])
    assert _run(stop, job_key="sync-1").exit_code == 1                             # rows 2-5 stay pending
    calls = len(ledger.calls)
    assert _run(stop, job_key="sync-1").exit_code == 0                             # abandoned (the default)
    assert len(ledger.calls) == calls
    assert [status for _, status, *_ in _outbox(tmp_path / "b")].count("pending") == 4


def test_abandoning_a_batch_of_rejected_rows_sends_nothing_again(tmp_path, ledger):
    job = _job(tmp_path, REJECTING)
    assert _run(job, job_key="sync-1").exit_code == 1
    ledger.accept_all = True
    assert _run(job, job_key="sync-1").exit_code == 0                      # failed_job_policy abandon (the default)
    assert len(ledger.calls) == 3
    assert [s for _, s, *_ in _outbox(tmp_path)] == ["applied", "failed", "applied", "failed", "applied"]
    assert [b["status"] for b in open_sqlite(str(tmp_path / "state.db")).list_batches("ledger_sync")] == ["abandoned"]


def test_a_call_the_vendor_rejects_fails_its_rows_without_holding_them(tmp_path, ledger):
    ledger.reject_call = 2
    result = _run(_job(tmp_path, FIVE, apply={"on_row_error": "continue"}))
    assert result.exit_code == 0, result.error
    assert [(status, code) for _, status, _, _, code in _outbox(tmp_path)] == [
        ("applied", None), ("applied", None), ("failed", "PERMISSION_DENIED"), ("failed", "PERMISSION_DENIED"),
        ("applied", None)]
    assert (result.outputs, result.rejected) == ({"push": 3}, {"push": 2})   # what a --summary and serve report
    assert result.apply_outputs == {"push"}
    assert describe_output("push", 3, result.rejected, result.apply_outputs) == "push 3 applied, 2 rejected"
    assert describe_output("table", 7, {}, result.apply_outputs) == "table 7 rows"


def test_state_list_shows_an_apply_output_s_rows_in_the_outbox_not_as_written(tmp_path, ledger, capsys):
    ledger.reject_call = 2
    assert _run(_job(tmp_path, FIVE, apply={"on_row_error": "continue"})).exit_code == 0
    capsys.readouterr()
    assert _state(tmp_path, "list") == 0
    header, row = capsys.readouterr().out.splitlines()
    assert "WRITTEN" in header and "OUTBOX" in header and "ROWS" not in header
    assert " 0        3 applied, 2 failed" in row          # nothing written to a table; the rows' outcomes
    assert _state(tmp_path, "list", "--json") == 0
    assert json.loads(capsys.readouterr().out)["outbox"] == {"applied": 3, "failed": 2}


def test_a_cut_short_call_is_held_for_a_non_idempotent_operation_then_resent_or_skipped(tmp_path, ledger, capsys):
    ledger.crash_on_call = 2
    job = _job(tmp_path, FIVE)
    first = _run(job, job_key="sync-1")                    # a job key: this work runs once; later runs recover it
    assert first.exit_code == 1 and "did not complete" in first.error
    assert [status for _, status, *_ in _outbox(tmp_path)] == ["applied", "applied", "in_flight", "in_flight",
                                                              "pending"]
    held = _run(job, job_key="sync-1")
    assert held.exit_code == 1 and "outcome is unknown" in held.error
    assert "`streamwright state resend --url URL %s`" % _batches(tmp_path)[0] in held.error
    assert len(ledger.calls) == 2                                          # nothing sent while held

    batch = open_sqlite(str(tmp_path / "state.db")).list_batches("ledger_sync")[0]["batch_id"]
    assert _state(tmp_path, "show", batch) == 0
    shown = json.loads(capsys.readouterr().out)
    assert [row["status"] for row in shown["outbox"]] == ["applied", "applied", "in_flight", "in_flight", "pending"]
    assert _state(tmp_path, "resend", batch) == 0
    assert "2 held row(s) will be sent again" in capsys.readouterr().out
    resumed = _run(job, job_key="sync-1")
    assert resumed.exit_code == 0, resumed.error
    assert [[row["key"] for row in rows] for _, _, rows in ledger.calls[2:]] == [[2, 3], [4]]
    assert _run(job, job_key="sync-1").exit_code == 0 and len(ledger.calls) == 4         # done: nothing re-applied
    assert [status for _, status, *_ in _outbox(tmp_path)] == ["applied"] * 5


def test_a_cut_short_call_of_an_idempotent_operation_is_sent_again(tmp_path, ledger):
    ledger.crash_on_call = 1
    job = _job(tmp_path, FIVE)
    job["outputs"][0]["operation"] = {"service": "conversions", "method": "upload", "arguments": {}}
    job["steps"][0]["sql"] = "SELECT key, name FROM (%s)" % FIVE
    assert _run(job, job_key="upload-1").exit_code == 1
    assert _run(job, job_key="upload-1").exit_code == 0
    assert [[row["key"] for row in rows] for _, _, rows in ledger.calls] == [[0, 1, 2], [0, 1, 2], [3, 4]]
    assert [(status, attempts) for _, status, attempts, _, _ in _outbox(tmp_path)] == [
        ("applied", 2)] * 3 + [("applied", 1)] * 2


def test_a_non_idempotent_call_is_never_retried_in_the_run(tmp_path, ledger):
    ledger.transient_calls = 5
    job = _job(tmp_path, FIVE)
    retrying = dict(job, outputs=[dict(job["outputs"][0], policy={"retry": {"max_attempts": 4}})])
    report = JOB_ENGINE.validate_job(retrying)
    assert report.valid and any("is not idempotent, so a call is sent once" in i.message for i in report.issues)
    result = _run(job)
    assert result.exit_code == 1 and "did not complete" in result.error
    assert len(ledger.calls) == 1
    assert [status for _, status, *_ in _outbox(tmp_path)][:2] == ["in_flight", "in_flight"]


BOOKKEEPING = ("SELECT {{ batch.id }} AS batch_id, count(*) FILTER (WHERE outcome.status = 'applied') AS applied, "
               "count(*) FILTER (WHERE outcome.status = 'failed') AS rejected, count(name) AS named FROM push")


def _bookkeeping(tmp_path, rows_sql):
    """The ledger job with a table output over push's results (bookkeeping), into wh.duckdb."""
    job = _job(tmp_path, rows_sql)
    job["connections"]["wh"] = {"provider": "duckdb", "path": str(tmp_path / "wh.duckdb")}
    job["outputs"].append({"name": "processed", "connection": "wh", "table": "processed", "mode": "merge",
                           "primary_key": ["batch_id"], "sql": BOOKKEEPING})
    job["runtime"]["state"].update(failed_job_policy="retry", max_job_attempts=3)
    return job


def _batches(tmp_path):
    """The job's batch ids, oldest first."""
    batches = open_sqlite(str(tmp_path / "state.db")).list_batches("ledger_sync")
    return [batch["batch_id"] for batch in sorted(batches, key=lambda batch: batch["batch_sequence"])]


def _processed(tmp_path):
    with duckdb.connect(str(tmp_path / "wh.duckdb")) as con:
        try:
            return con.execute("SELECT * FROM processed ORDER BY ALL").fetchall()
        except duckdb.CatalogException:
            return None


def test_an_output_over_apply_results_is_written_after_delivery_from_every_row_of_the_batch(tmp_path, ledger):
    job = _bookkeeping(tmp_path, REJECTING)
    assert _run(job, job_key="feed-1").exit_code == 1                 # 2 rows rejected: the batch fails, unrecorded
    assert _processed(tmp_path) is None
    ledger.accept_all = True
    assert _run(job, job_key="feed-1").exit_code == 0                 # the retry sends those 2, then records it
    assert _processed(tmp_path) == [(_batches(tmp_path)[0], 5, 0, 5)]
    assert _run(job, job_key="feed-1").exit_code == 0 and len(_processed(tmp_path)) == 1


@pytest.mark.parametrize(("rows_sql", "calls", "recorded"), [
    (FIVE, 3, (5, 0, 5)),
    (FIVE + " LIMIT 0", 0, (0, 0, 0))])                               # no row: the columns pinned with the batch
def test_a_failed_write_after_delivery_fails_the_batch_and_its_retry_sends_nothing_again(tmp_path, ledger, rows_sql,
                                                                                         calls, recorded):
    with duckdb.connect(str(tmp_path / "wh.duckdb")) as con:          # a table the row cannot go into
        con.execute("CREATE TABLE processed (batch_id VARCHAR, applied DATE, rejected BIGINT, named BIGINT)")
    job = _bookkeeping(tmp_path, rows_sql)
    failed = _run(job, job_key="feed-1")
    assert failed.exit_code == 1 and "processed" in failed.error and len(ledger.calls) == calls
    batch = open_sqlite(str(tmp_path / "state.db")).list_batches("ledger_sync")[0]
    assert batch["status"] == "failed" and batch["manifest"]["delivered"] is True
    with duckdb.connect(str(tmp_path / "wh.duckdb")) as con:
        con.execute("DROP TABLE processed")
    assert _run(job, job_key="feed-1").exit_code == 0                 # a new run: no step is built, nothing resent
    assert len(ledger.calls) == calls and _processed(tmp_path) == [(batch["batch_id"], *recorded)]
    assert [b["status"] for b in open_sqlite(str(tmp_path / "state.db")).list_batches("ledger_sync")] == ["completed"]


def test_forget_key_lets_a_job_key_an_abandoned_batch_holds_run_again(tmp_path, ledger, capsys):
    with duckdb.connect(str(tmp_path / "wh.duckdb")) as con:
        con.execute("CREATE TABLE processed (batch_id VARCHAR, applied DATE, rejected BIGINT, named BIGINT)")
    job = _bookkeeping(tmp_path, FIVE)
    del job["runtime"]["state"]["failed_job_policy"], job["runtime"]["state"]["max_job_attempts"]   # abandon
    assert _run(job, job_key="feed-1").exit_code == 1 and len(ledger.calls) == 3      # sent, then unrecorded
    assert _state(tmp_path, "forget-key", "--job", "ledger_sync", "feed-1") == 1
    assert "retry or abandon it first" in capsys.readouterr().err
    assert _run(job, job_key="feed-1").exit_code == 0 and len(ledger.calls) == 3      # abandoned; the key holds it
    with duckdb.connect(str(tmp_path / "wh.duckdb")) as con:
        con.execute("DROP TABLE processed")
    assert _state(tmp_path, "forget-key", "--job", "ledger_sync", "feed-1") == 0
    assert "%s: job key 'feed-1' forgotten" % _batches(tmp_path)[0] in capsys.readouterr().out
    assert _run(job, job_key="feed-1").exit_code == 0 and len(ledger.calls) == 6      # processed again, recorded
    assert _processed(tmp_path) == [(_batches(tmp_path)[1], 5, 0, 5)]
    assert _state(tmp_path, "forget-key", "--job", "ledger_sync", "--scope", "x", "feed-1") == 1
    assert "no batch of job ledger_sync in scope 'x' has job key 'feed-1'" in capsys.readouterr().err


def test_an_output_written_after_delivery_reads_only_results_and_job_key_with_abandon_warns(tmp_path, ledger):
    job = _bookkeeping(tmp_path, FIVE)
    job["runtime"]["state"]["job_key"] = "feed-1"
    assert JOB_ENGINE.validate_job(job).valid and not _codes(job)          # results, config and {{ batch.* }}
    job["outputs"][1]["sql"] = BOOKKEEPING + " JOIN entries USING (key)"     # a step: a retry does not build it
    assert ("bad-reference", "outputs[1].sql") in _codes(job)
    job["outputs"][1]["sql"] = BOOKKEEPING + " CROSS JOIN _commits"
    assert ("bad-reference", "outputs[1].sql") in _codes(job)
    job["outputs"][1]["sql"] = BOOKKEEPING
    del job["runtime"]["state"]["failed_job_policy"], job["runtime"]["state"]["max_job_attempts"]
    warned = JOB_ENGINE.validate_job(job)
    assert warned.valid and ("job-key-abandon", "runtime.state.job_key") in _codes(job)
    assert "forget-key" in " ".join(issue.message for issue in warned.issues)


def _limiters(monkeypatch):
    """The rate limiters that are waited on, in order (they never sleep)."""
    limiters = []

    class Limiter(policies.RateLimiter):
        def wait(self):
            limiters.append(self)

    monkeypatch.setattr(policies, "RateLimiter", Limiter)
    return limiters


def test_the_rate_limit_of_an_apply_output_holds_across_the_batches_a_run_relays(tmp_path, ledger, monkeypatch):
    limiters = _limiters(monkeypatch)
    ledger.crash_on_call = 1
    job = _job(tmp_path, FIVE, policy={"rate_limit": {"requests": 100, "per": "1s"}})
    job["outputs"][0]["operation"] = {"service": "conversions", "method": "upload", "arguments": {}}
    job["steps"][0]["sql"] = "SELECT key, name FROM (%s)" % FIVE
    assert _run(job).exit_code == 1
    limiters.clear()
    assert _run(job).exit_code == 0                         # relays the first batch, then runs and relays a second
    assert len(limiters) == 4 and len({id(limiter) for limiter in limiters}) == 1


def test_a_connections_rate_limit_with_shared_by_is_one_limiter_for_all_its_outputs(tmp_path, ledger, monkeypatch):
    limiters = _limiters(monkeypatch)
    job = _job(tmp_path, FIVE)
    job["connections"]["ledger"]["policy"] = {"rate_limit": {"requests": 100, "per": "1s",
                                                             "shared_by": "{{ config.account }}"}}
    job["outputs"].append(dict(job["outputs"][0], name="push_again"))
    assert JOB_ENGINE.validate_job(job).valid                        # an SDK connection takes policy.rate_limit
    assert _run(job).exit_code == 0
    assert len(limiters) > 2 and len({id(limiter) for limiter in limiters}) == 1
    limiters.clear()
    (tmp_path / "b").mkdir()
    job = _job(tmp_path / "b", FIVE)
    job["connections"]["ledger"]["policy"] = {"rate_limit": {"requests": 100, "per": "1s"}}
    job["outputs"].append(dict(job["outputs"][0], name="push_again"))
    assert _run(job).exit_code == 0
    assert len({id(limiter) for limiter in limiters}) == 2          # without shared_by: one per output, as before


def test_the_apply_rows_cap_stops_a_runaway_batch_before_any_call(tmp_path, ledger):
    job = _job(tmp_path, FIVE)
    job["runtime"]["limits"] = {"apply_rows": 4}
    result = _run(job)
    assert result.exit_code == 1 and "runtime.limits.apply_rows" in result.error
    assert ledger.calls == []


class _Tags(logging.Handler):
    """The text tags of the lines logged while it is attached (stamped as the CLI's record factory does)."""

    def __init__(self):
        super().__init__(logging.INFO)
        self.tags = []

    def emit(self, record):
        stamp(record)
        self.tags.append(record.context_tag)


def test_a_run_names_itself_in_its_log_lines_and_batches(tmp_path, ledger):
    handler, logger = _Tags(), logging.getLogger("streamwright")
    level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        assert _run(_job(tmp_path, FIVE), request_id="sw_test-request-1").exit_code == 0
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)
    assert any(tag.endswith("req=sw_test-request-1]") for tag in handler.tags)
    with sqlite3.connect(str(tmp_path / "state.db")) as con:
        assert json.loads(con.execute("SELECT metadata FROM sw_jobs").fetchone()[0])["request_id"] == \
            "sw_test-request-1"
    from_cli = _run(_job(tmp_path / "x", FIVE)) if (tmp_path / "x").mkdir() is None else None
    with sqlite3.connect(str(tmp_path / "x" / "state.db")) as con:
        minted = json.loads(con.execute("SELECT metadata FROM sw_jobs").fetchone()[0])["request_id"]
    assert from_cli.exit_code == 0 and minted.startswith("sw_") and len(minted) == 25


def test_skip_marks_held_rows_failed_and_the_next_run_carries_on(tmp_path, ledger, capsys):
    ledger.crash_on_call = 1
    job = _job(tmp_path, FIVE, apply={"on_row_error": "continue"})
    assert _run(job, job_key="sync-2").exit_code == 1
    batch = open_sqlite(str(tmp_path / "state.db")).list_batches("ledger_sync")[0]["batch_id"]
    assert _state(tmp_path, "skip", batch, "--output", "push") == 0
    assert _run(job, job_key="sync-2").exit_code == 0
    assert [(status, code) for _, status, _, _, code in _outbox(tmp_path)] == [
        ("failed", "UNKNOWN_OUTCOME")] * 2 + [("applied", None)] * 3


REJECTS = "SELECT k AS key, 'n' || k AS name, k % 2 = 1 AS reject FROM range(5) t(k) ORDER BY k"
FAILED_ROWS = MappingProxyType({
    "sql": "SELECT outcome.row AS row, key, outcome.error_code AS code, outcome.error_message AS error FROM push "
           "WHERE outcome.status = 'failed' ORDER BY outcome.row",
    "message": "row {row} (key {key}) of {{ batch.id }}: {code}: {error}", "level": "warning"})


def _output_lines(caplog):
    """The lines of an output's `log:` (not its calls' timings)."""
    return [record.getMessage() for record in caplog.records
            if record.name == "streamwright.output" and getattr(record, "event", None) != "apply_call"]


def test_an_apply_outputs_log_selects_from_its_results_once_the_rows_are_sent(tmp_path, ledger, caplog):
    caplog.set_level(logging.DEBUG, logger="streamwright.output")
    result = _run(_job(tmp_path, REJECTS, apply={"on_row_error": "continue"}, log=dict(FAILED_ROWS)))
    assert result.exit_code == 0, result.error
    batch = result.batches[0]
    assert _output_lines(caplog) == ["output push: row 2 (key 1) of %s: REJECTED: rejected 1" % batch,
                                     "output push: row 4 (key 3) of %s: REJECTED: rejected 3" % batch]
    calls = [record for record in caplog.records if getattr(record, "event", None) == "apply_call"]
    assert [record.getMessage().rsplit(",", 1)[0] for record in calls] == [
        "output push: call 1/3: 2 row(s), 1 applied, 1 failed", "output push: call 2/3: 2 row(s), 1 applied, 1 failed",
        "output push: call 3/3: 1 row(s), 1 applied, 0 failed"]                  # then the call's seconds
    assert all(record.duration_ms >= 0 for record in calls)
    # without sql, every row; a placeholder reaches into the outcome and what the vendor returned
    caplog.clear()
    (tmp_path / "b").mkdir()
    every = {"message": "{key}: {outcome.status} {outcome.result.id}", "max_rows": 3}
    assert _run(_job(tmp_path / "b", REJECTS, apply={"on_row_error": "continue"}, log=every)).exit_code == 0
    assert _output_lines(caplog) == ["output push: 0: applied e-0", "output push: 1: failed null",
                                     "output push: 2: applied e-2", "output push: ... and 2 more row(s)"]


def test_an_apply_outputs_log_can_leave_out_the_rows_an_error_rule_ignored(tmp_path, ledger, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.output")
    unknown = {"sql": "SELECT key, outcome.tag AS tag, outcome.error_code AS code FROM push WHERE outcome.status = "
                      "'failed' AND outcome.then <> 'ignore' ORDER BY outcome.row",
               "message": "{key} {tag} {code}", "level": "warning"}
    assert _run(_tagged(tmp_path, on_row_error="continue", error_rules=KNOWN, log=unknown)).exit_code == 0
    assert _output_lines(caplog) == ["output push: 3 bad_email BAD_EMAIL", "output push: 4 unclassified OTHER"]


def test_an_apply_outputs_log_may_be_a_list_each_entry_logged_in_turn(tmp_path, ledger, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.output")
    per_code = {"sql": "SELECT outcome.error_code AS code, count(*) AS n FROM push WHERE outcome.status = 'failed' "
                       "GROUP BY ALL ORDER BY code", "message": "{code}: {n} row(s)"}
    broken = {"sql": "SELECT nothing FROM push", "message": "{nothing}"}
    rows = {"sql": "SELECT key FROM push WHERE outcome.status = 'failed' ORDER BY key", "message": "{key}",
            "max_rows": 1}
    job = _job(tmp_path, REJECTS, apply={"on_row_error": "continue"}, log=[per_code, broken, rows])
    assert _run(job).exit_code == 0
    lines = _output_lines(caplog)
    assert lines[0] == "output push: REJECTED: 2 row(s)"
    assert lines[1].startswith("output push: its log[1]: cannot run: Binder Error")   # the next entry still runs
    assert lines[2:] == ["output push: 1", "output push: ... and 1 more row(s)"]
    assert ("bad-value", "outputs[0].log[1]") in _codes(_job(tmp_path, FIVE, log=[per_code, dict(rows, sql="DROP x")]))
    assert ("missing-key", "outputs[0].log[0].message") in _codes(_job(tmp_path, FIVE, log=[{"sql": "SELECT 1"}]))


def test_an_apply_outputs_log_runs_before_rejected_rows_fail_the_batch_and_never_fails_a_run(tmp_path, ledger, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.output")
    failed = _run(_job(tmp_path, REJECTS, log=dict(FAILED_ROWS)))
    assert failed.exit_code == 1 and "2 row(s) were rejected" in failed.error
    assert len(_output_lines(caplog)) == 2
    caplog.clear()
    (tmp_path / "b").mkdir()
    reading = {"sql": "SELECT * FROM read_csv('%s')" % (tmp_path / "state.db"), "message": "{key}"}
    assert _run(_job(tmp_path / "b", REJECTS, apply={"on_row_error": "continue"}, log=reading)).exit_code == 0
    assert _output_lines(caplog)[0].startswith("output push: its log: cannot run: Permission Error")
    caplog.clear()
    (tmp_path / "c").mkdir()
    served = _run(_job(tmp_path / "c", REJECTS, apply={"on_row_error": "continue"}, log=dict(FAILED_ROWS)),
                  log_row_values=False)
    assert served.exit_code == 0
    assert _output_lines(caplog) == ["output push: 2 row(s) (row values are not logged by streamwright serve)"]


def test_only_an_apply_output_takes_a_log_and_its_sql_is_one_select(tmp_path, ledger):
    assert JOB_ENGINE.validate_job(_job(tmp_path, FIVE, log=dict(FAILED_ROWS))).valid
    deleting = dict(FAILED_ROWS, sql="DELETE FROM push")
    assert ("bad-value", "outputs[0].log") in _codes(_job(tmp_path, FIVE, log=deleting))
    assert ("bad-value", "outputs[0].log") in _codes(_job(tmp_path, FIVE, log={"message": "{"}))
    job = _job(tmp_path, FIVE)
    job["connections"]["out"] = {"provider": "files", "roots": [str(tmp_path)]}
    job["outputs"].append({"name": "copy", "connection": "out", "step": "entries", "path": "copy", "format": "csv",
                           "mode": "overwrite", "log": {"message": "{key}"}})
    assert ("unsupported-key", "outputs[1].log") in _codes(job)


def test_serve_refuses_a_settable_input_spliced_into_a_log_sql(tmp_path, ledger):
    job = _job(tmp_path, FIVE, log={"message": "{name}",
                                    "sql": "SELECT name FROM push WHERE name <> '{{ config.account }}'"})
    path = tmp_path / "job.yaml"
    path.write_text(yaml.safe_dump(job))
    entry = JobEntry(name="sync", manifest=str(path), principals=(), bound={}, payload_max_bytes=None,
                     server_options={}, concurrency=None, rate=None, timeout_seconds=60, wait_seconds=0,
                     on_busy="reject")
    _, problems, _ = served_job(entry)
    assert any("config input 'account' (settable by callers) is used in outputs[0].log.sql" in problem
               for problem in problems)
    job["outputs"][0]["log"] = [{"message": "{name}"}, job["outputs"][0]["log"]]
    path.write_text(yaml.safe_dump(job))
    assert any("is used in outputs[0].log[1].sql" in problem for problem in served_job(entry)[1])


JOINED = ("SELECT e.key, CASE WHEN e.key = 4 THEN 'skipped' ELSE coalesce(p.outcome.status, 'not_sent') END AS status, "
          "p.outcome.result->>'$.id' AS id, p.outcome.error_code AS error "
          "FROM entries AS e LEFT JOIN push AS p ON p.key = e.key ORDER BY e.key")


def _answering(tmp_path, sent="key < 3", sql=JOINED, **output):
    """REJECTS's rows 0-2 sent (1 rejected), 3 not sent, 4 skipped by the job; `answer` says how each fared."""
    job = _job(tmp_path, REJECTS, **output)
    del job["outputs"][0]["step"]
    job["outputs"][0]["sql"] = "SELECT key, name, reject FROM entries WHERE %s" % sent
    job["connections"]["caller"] = {"provider": "response"}
    job["outputs"].append({"name": "answer", "connection": "caller", "sql": sql})
    return job


def test_a_response_joins_the_rows_an_apply_output_sent_and_how_each_fared_with_the_rest(tmp_path, ledger):
    result = _run(_answering(tmp_path, apply={"on_row_error": "continue"}))
    assert result.exit_code == 0, result.error
    assert result.responses["answer"] == {"rows": [
        {"key": 0, "status": "applied", "id": "e-0", "error": None},
        {"key": 1, "status": "failed", "id": None, "error": "REJECTED"},
        {"key": 2, "status": "applied", "id": "e-2", "error": None},
        {"key": 3, "status": "not_sent", "id": None, "error": None},
        {"key": 4, "status": "skipped", "id": None, "error": None}], "total": 5, "complete": True, "truncated": False}
    assert result.outputs["answer"] == 5
    (tmp_path / "b").mkdir()                      # rejected rows fail the run (on_row_error: fail); it still answers
    failed = _run(_answering(tmp_path / "b"))
    assert failed.exit_code == 1 and [row["status"] for row in failed.responses["answer"]["rows"]] == [
        "applied", "failed", "applied", "not_sent", "skipped"]
    (tmp_path / "c").mkdir()                      # nothing to send: an empty results table, no call
    calls = len(ledger.calls)
    quiet = _run(_answering(tmp_path / "c", sent="false"))
    assert quiet.exit_code == 0 and len(ledger.calls) == calls
    assert [row["status"] for row in quiet.responses["answer"]["rows"]] == ["not_sent"] * 4 + ["skipped"]
    (tmp_path / "d").mkdir()                      # batch constants in the apply output's sql and the response's
    stamped = JOINED.replace("SELECT e.key,", "SELECT e.key, {{ batch.ts }} IS NOT NULL AS pinned,")
    pinned = _run(_answering(tmp_path / "d", sent="{{ batch.id }} IS NULL", sql=stamped))
    assert pinned.exit_code == 0, pinned.error
    assert pinned.responses["answer"]["complete"] and {row["pinned"] for row in pinned.responses["answer"]["rows"]} == {
        True}


def test_a_cut_short_delivery_answers_with_its_outcomes_so_far_and_a_later_run_from_the_results_alone(tmp_path,
                                                                                                      ledger):
    ledger.crash_on_call = 2
    job = _answering(tmp_path, sent="true", sql="SELECT e.key, p.outcome.status AS status FROM entries AS e "
                                                "LEFT JOIN push AS p ON p.key = e.key ORDER BY e.key")
    job["outputs"][0]["operation"] = {"service": "conversions", "method": "upload", "arguments": {}}
    job["outputs"][0]["sql"] = "SELECT key, name FROM entries"
    job["outputs"].append({"name": "sent", "connection": "caller",
                           "sql": "SELECT key, outcome.status AS status FROM push ORDER BY key"})
    first = _run(job, job_key="upload-1")
    assert first.exit_code == 1
    assert first.responses["answer"]["reason"] == "delivery-incomplete" and not first.responses["answer"]["complete"]
    assert [row["status"] for row in first.responses["answer"]["rows"]] == ["applied"] * 3 + [None] * 2
    ledger.crash_on_call = None
    (tmp_path / "b").mkdir()                     # cut short before any outcome: no rows were sent
    ledger.calls.clear()
    ledger.crash_on_call = 1
    nothing = _run(_answering(tmp_path / "b", sent="true", sql=job["outputs"][-2]["sql"]))
    assert nothing.exit_code == 1 and nothing.responses["answer"]["reason"] == "delivery-incomplete"
    assert [row["status"] for row in nothing.responses["answer"]["rows"]] == [None] * 5
    later = _run(job, job_key="upload-1")         # delivers the batch the first run built: no steps now
    assert later.exit_code == 0, later.error
    assert later.responses["answer"] == {"rows": [], "total": 0, "complete": False, "truncated": False,
                                         "reason": "steps-not-built"}
    assert later.responses["sent"]["rows"] == [{"key": 3, "status": "applied"}, {"key": 4, "status": "applied"}]


def test_serve_refuses_a_settable_input_spliced_into_an_operations_query(tmp_path, ledger):
    job = _job(tmp_path, FIVE)
    job["spec"]["config"]["name"] = {"type": "string", "default": "x"}
    job["steps"].insert(0, {"name": "found", "connection": "ledger", "operation": {
        "service": "entries", "method": "search", "arguments": {"query": "name = '{{ config.name }}'"}}})
    path = tmp_path / "job.yaml"
    path.write_text(yaml.safe_dump(job))
    entry = JobEntry(name="sync", manifest=str(path), principals=(), bound={}, payload_max_bytes=None,
                     server_options={}, concurrency=None, rate=None, timeout_seconds=60, wait_seconds=0,
                     on_busy="reject")
    _, problems, _ = served_job(entry)
    assert any("config input 'name' (settable by callers) is used in steps[0].operation.arguments.query" in problem
               for problem in problems)
