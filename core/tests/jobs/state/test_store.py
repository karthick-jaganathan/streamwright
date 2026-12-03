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

"""State store contract suite: the same tests against SQLite, DuckDB, PostgreSQL 16 and MySQL 8 (TST-02)."""

import datetime
import importlib
import logging
import os
import sqlite3
import threading
import time

import duckdb
import pytest

from streamwright.core.jobs.state import (
    JobKeyTakenError,
    LeaseHeldError,
    MigrationsPendingError,
    MySQLDialect,
    PostgresDialect,
    SqliteDialect,
    SqlStateStore,
    StaleLeaseError,
    StateError,
    StateStore,
    open_sqlite,
    open_store,
)
from streamwright.core.jobs.state.target import describe_connection, describe_url
from streamwright.core.jobs.state.url import open_url
from streamwright.core.jobs.types import WriteReceipt

PG_DSN = os.environ.get("STREAMWRIGHT_TEST_PG_DSN")
MYSQL_URL = os.environ.get("STREAMWRIGHT_TEST_MYSQL_URL")
INITIAL = importlib.import_module("streamwright.core.jobs.state.migrations.0001_initial_schema")


@pytest.fixture(params=["sqlite", "duckdb", "postgres", "mysql"])
def store(request, tmp_path):
    if request.param == "sqlite":
        found = open_sqlite(str(tmp_path / "state.db"))
    elif request.param == "duckdb":
        con = duckdb.connect(str(tmp_path / "state.duckdb"))
        request.addfinalizer(con.close)
        found = open_store(con.cursor, "duckdb", catalog="state")
    elif request.param == "postgres":
        schema = request.getfixturevalue("pg_schema")
        psycopg = pytest.importorskip("psycopg")
        found = open_store(lambda: psycopg.connect(PG_DSN), "postgres", schema=schema)
    else:
        found = open_url(MYSQL_URL, schema=request.getfixturevalue("mysql_database"))
    found.initialize()
    return found


def _batch(store, lease, batch_id, status="received", **kwargs):
    sequence = kwargs.pop("batch_sequence", None) or store.next_batch_sequence(lease, kwargs.get("scope", ""))
    store.record_batch(lease, batch_id, status, {"pinned": {}}, batch_sequence=sequence, **kwargs)
    return sequence


def test_store_implements_the_protocol_and_migrates_once(store):
    assert isinstance(store, StateStore)
    store.initialize()
    assert store.schema_version() == 1


def test_a_store_that_lacks_tables_added_to_the_initial_migration_gets_them_from_migrate(store):
    runner = store.migrations()
    store._run(lambda conn: [store._x(conn, "DROP TABLE {%s}" % name) for name in ("sw_cache_parts", "sw_cache")])
    assert runner.missing_tables() == ["sw_cache", "sw_cache_parts"] and not store.check_schema()
    assert runner.pending() == ["0001_initial_schema (sw_cache, sw_cache_parts)"]
    with pytest.raises(MigrationsPendingError, match=r"0001_initial_schema \(sw_cache, sw_cache_parts\)"):
        store.prepare(migrate=False)
    plan = runner.apply(dry_run=True)
    assert [item["description"] for item in plan] == ["Create the tables this store lacks: sw_cache, sw_cache_parts"]
    assert any("sw_cache_parts" in statement for statement in plan[0]["statements"])
    assert runner.apply() == [{"version": 1, "name": "0001_initial_schema", "store_id": store.store_identity(),
                               "created": ["sw_cache", "sw_cache_parts"]}]
    assert store.check_schema() and runner.pending() == [] and store.cache_list() == [] and runner.apply() == []


def test_runs_are_recorded_listed_newest_first_with_each_jobs_latest_and_purged(store):
    started = datetime.datetime(2026, 11, 29, 6, 0, tzinfo=datetime.UTC)
    for job, run_id, minutes, status in (("a", "r1", 0, "succeeded"), ("a", "r2", 10, "failed"),
                                          ("b", "r3", 5, "succeeded")):
        store.record_run(job, run_id, {"started_at": started + datetime.timedelta(minutes=minutes),
                                       "finished_at": started + datetime.timedelta(minutes=minutes, seconds=2.5),
                                       "status": status, "error": "lookup 'accounts': cannot connect" if
                                       status == "failed" else None, "unbatched_failures": int(status == "failed"),
                                       "owner_id": "host:1"})
    runs = store.list_runs("a")
    assert [(run["run_id"], run["status"], run["duration_ms"]) for run in runs] == [("r2", "failed", 2500),
                                                                                    ("r1", "succeeded", 2500)]
    assert runs[0]["error_message"] == "lookup 'accounts': cannot connect" and runs[0]["unbatched_failures"] == 1
    assert runs[0]["started_at"].startswith("2026-11-29T06:10:00")
    assert [(run["job_name"], run["run_id"]) for run in store.latest_runs()] == [("a", "r2"), ("b", "r3")]
    assert [run["run_id"] for run in store.list_runs(since=started + datetime.timedelta(minutes=4))] == ["r2", "r3"]
    store.record_run("a", "r2", {"started_at": started + datetime.timedelta(minutes=10),
                                 "finished_at": started + datetime.timedelta(minutes=11), "status": "succeeded"})
    assert store.list_runs("a", limit=1)[0]["status"] == "succeeded"      # recorded again: replaced
    assert store.purge_runs("a", started + datetime.timedelta(minutes=5)) == 1 and len(store.list_runs("a")) == 1


def test_a_runs_log_is_recorded_when_it_starts_replaced_when_it_ends_listed_and_purged(store):
    started = datetime.datetime(2026, 12, 1, 9, 30, tzinfo=datetime.UTC)
    path = "2026/12/01/feeds.sw_a.20261201T093000Z.log"
    store.record_run_log("feeds", "sw_a", {"host": "m1", "path": path, "status": "writing", "started_at": started})
    found = store.get_run_log("feeds", "sw_a")
    assert (found["status"], found["path"], found["host"], found["finished_at"], found["blocks"]) == (
        "writing", path, "m1", None, None)
    assert found["started_at"].startswith("2026-12-01T09:30:00")
    store.record_run_log("feeds", "sw_a", {"host": "m1", "path": path + ".gz", "status": "cut", "started_at": started,
                                           "finished_at": started + datetime.timedelta(seconds=5), "bytes": 5 << 30,
                                           "stored_bytes": 300, "line_count": 12, "error_count": 1,
                                           "warning_count": 2,
                                           "blocks": [[0, 0], [150, 6]]})
    found = store.get_run_log(None, "sw_a")                        # recorded again: replaced
    assert (found["status"], found["path"], found["bytes"], found["line_count"], found["blocks"]) == (
        "cut", path + ".gz", 5 << 30, 12, [[0, 0], [150, 6]])
    store.record_run_log("other", "sw_a", {"path": "x.log", "status": "writing", "started_at": started})
    with pytest.raises(ValueError, match="several jobs"):
        store.get_run_log(None, "sw_a")
    store.record_run_log("feeds", "sw_dead", {"path": "y.log", "status": "writing", "started_at": started})
    listed = store.list_run_logs(["sw_a", "sw_dead", "sw_none"])
    assert sorted((log["job_name"], log["run_id"]) for log in listed) == [("feeds", "sw_a"), ("feeds", "sw_dead"),
                                                                          ("other", "sw_a")]
    assert all("blocks" not in log for log in listed)
    with pytest.raises(ValueError, match="unknown run log status"):
        store.record_run_log("feeds", "sw_b", {"path": "z.log", "status": "done", "started_at": started})
    store.purge_runs("feeds", started + datetime.timedelta(days=1))   # also the run that died (by its start)
    assert store.get_run_log("feeds", "sw_a") is None and store.get_run_log("feeds", "sw_dead") is None
    assert store.get_run_log("other", "sw_a") is not None


def test_a_run_keeps_what_failed_in_it_and_runs_list_by_status_period_sort_and_page(store):
    started = datetime.datetime(2026, 11, 29, 6, 0, tzinfo=datetime.UTC)
    failures = [{"item": "account=502 feed=f%d" % n, "job_ids": ["j-%d" % n] if n else [], "error": "boom %d" % n}
                for n in range(205)]
    for run_id, minutes, status, seconds in (("r1", 0, "failed", 9), ("r2", 1, "succeeded", 1), ("r3", 2, "failed", 4)):
        start = started + datetime.timedelta(minutes=minutes)
        store.record_run("feeds", run_id, {"started_at": start, "status": status,
                                           "finished_at": start + datetime.timedelta(seconds=seconds),
                                           "failures": failures if run_id == "r1" else []})
    run = store.get_run("feeds", "r1")
    assert run["status"] == "failed" and len(run["failures"]) == 200                   # the first 200 kept
    assert run["failures"][:2] == [
        {"item": "account=502 feed=f0", "job_ids": [], "error_message": "boom 0", "status": "failed"},
        {"item": "account=502 feed=f1", "job_ids": ["j-1"], "error_message": "boom 1", "status": "failed"}]
    assert store.get_run(None, "r3")["failures"] == [] and store.get_run("feeds", "nope") is None
    assert [r["run_id"] for r in store.list_runs(statuses=("failed",))] == ["r3", "r1"]
    assert [r["run_id"] for r in store.list_runs(sort="duration", descending=False)] == ["r2", "r3", "r1"]
    assert [r["run_id"] for r in store.list_runs(limit=1, offset=1)] == ["r2"]
    assert [r["run_id"] for r in store.list_runs(since=started + datetime.timedelta(minutes=1),
                                                 until=started + datetime.timedelta(minutes=2))] == ["r2"]
    assert store.count_runs("feeds", statuses=("failed",)) == 2 and store.count_runs() == 3
    store.record_run("feeds", "r1", {"started_at": started, "finished_at": started, "status": "failed",
                                     "failures": failures[:1]})
    assert len(store.get_run("feeds", "r1")["failures"]) == 1                          # recorded again: replaced
    assert store.purge_runs("feeds", started + datetime.timedelta(minutes=1, seconds=30)) == 2
    assert store.get_run("feeds", "r1") is None and store.count_runs() == 1
    store.record_run("held", "r4", {"started_at": started, "finished_at": started, "status": "busy", "failures": [
        {"item": "account=503", "error": "held by run-9", "status": "busy"}]})
    busy = store.get_run("held", "r4")
    assert (busy["status"], busy["failures"][0]["status"]) == ("busy", "busy")


def test_lease_is_exclusive_until_released_or_expired(store):
    lease = store.acquire_lease("job", "worker-a", 300)
    assert lease.epoch == 1 and lease.expires_at.endswith("Z")
    with pytest.raises(LeaseHeldError):
        store.acquire_lease("job", "worker-b", 300)
    assert store.renew_owner("job", "worker-a", 600) == {""}
    assert store.get_lease("job")["expires_at"] > lease.expires_at
    store.release_lease(lease)
    assert store.get_lease("job") is None                               # a row lives while it is held
    taken = store.acquire_lease("job", "worker-b", 300)
    assert taken.epoch == 2                                             # the refused take used no number


def test_an_expired_lease_is_taken_over_and_the_old_worker_is_fenced(store):
    if store._dialect.name == "mysql":
        pytest.xfail("MySQL timestamps are DATETIME (whole seconds, rounded): a lease may outlive its expiry by 0.5 s")
    old = store.acquire_lease("job", "worker-a", 0)          # expires at once (database clock)
    with pytest.raises(StaleLeaseError):
        store.check_lease(old)
    new = store.acquire_lease("job", "worker-b", 300)
    assert new.epoch == old.epoch + 1
    store.check_lease(new)
    assert store.renew_owner("job", "worker-a", 300) == set()           # its heartbeat finds the row gone
    for write in (lambda: store.record_batch(old, "b1", "received", {}, batch_sequence=1),
                  lambda: store.commit_batch(old, "b1", {}, {}, [("p", "h", "s")])):
        with pytest.raises(StaleLeaseError):
            write()


def test_an_expired_lease_another_take_relied_on_is_deleted_and_never_renewed_back(store):
    if store._dialect.name == "mysql":
        pytest.xfail("MySQL timestamps are DATETIME (whole seconds, rounded): a lease may outlive its expiry by 0.5 s")
    child = store.acquire_lease("job", "run-a", 0, tokens=["scope:a:b"])        # expires at once
    parent = store.acquire_lease("job", "run-b", 300, tokens=["scope:a"])       # relies on it being gone
    assert store.get_lease("job", "scope:a:b") is None                         # so it is deleted
    assert store.renew_owner("job", "run-a", 300) == set()                     # run a's heartbeat finds it lost
    with pytest.raises(StaleLeaseError):
        store.check_lease(child)
    store.check_lease(parent)
    store.acquire_lease("job", "run-c", 0, tokens=["scope:z"])
    assert store.renew_owner("job", "run-c", 300) == set() and not store.get_lease("job", "scope:z")["held"]


def test_batch_status_machine_keeps_the_status_it_failed_from(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1")
    store.record_batch(lease, "b1", "processing", {"pinned": {"x": 1}})
    with pytest.raises(StateError):
        store.record_batch(lease, "b1", "completed", {})
    store.record_batch(lease, "b1", "failed", {"pinned": {"x": 1}}, error="boom")
    failed = store.get_batch("job", "b1")
    assert (failed["status"], failed["failed_from"], failed["error"]) == ("failed", "processing", "boom")
    with pytest.raises(StateError):
        store.record_batch(lease, "b1", "processing", {})       # only retry_batch leaves failed
    assert store.retry_batch(lease, "b1") == "processing"
    resumed = store.get_batch("job", "b1")
    assert (resumed["status"], resumed["failed_from"], resumed["error"]) == ("processing", None, None)
    assert resumed["manifest"] == {"pinned": {"x": 1}}
    with pytest.raises(StateError):
        store.retry_batch(lease, "b1")


def test_batch_sequence_never_comes_back_after_a_purge(store):
    lease = store.acquire_lease("job", "w", 300)
    sequence = _batch(store, lease, "b1")
    for status in ("processing", "committed", "acked", "completed"):
        store.record_batch(lease, "b1", status, {})
    future = datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1)
    assert store.purge_batches("job", future) == 1
    assert store.get_batch("job", "b1") is None
    assert store.next_batch_sequence(lease) == sequence + 1


def test_batch_numbers_are_consecutive_whatever_leases_are_taken(store):
    first = store.acquire_lease("job", "w1", 300, tokens=("scope:a",))
    one = store.next_batch_sequence(first)
    second = store.acquire_lease("job", "w2", 300, tokens=("scope:b",))
    assert (one, store.next_batch_sequence(second), store.next_batch_sequence(first)) == (1, 2, 3)
    assert (first.epoch, second.epoch) == (1, 2)                       # the epochs: a counter of their own


def test_an_acknowledgement_holds_until_its_batch_is_retried_resent_skipped_or_purged(store):
    lease = store.acquire_lease("job", "w", 300, tokens=["scope:a", "scope:b"])
    _batch(store, lease, "a1", status="processing", scope="a")
    store.record_batch(lease, "a1", "failed", {}, error="boom")
    assert store.batch_problem("job", "a1", "failed") == "failed"
    assert store.ack("job", [("a1", "failed", "a"), ("sw_1", "run", "")], note="known", acked_by="me@h") == 2
    assert store.ack("job", [("a1", "failed", "a")], note="again", acked_by="me@h") == 0    # its note replaced
    found = store.acks_of({"job": ["a1", "nope"]})
    assert list(found) == [("job", "a1")] and (found[("job", "a1")]["note"], found[("job", "a1")]["scope"]) == (
        "again", "a")
    assert {(ack["target"], ack["kind"]) for ack in store.list_acks("job")} == {("a1", "failed"), ("sw_1", "run")}
    store.retry_batch(lease, "a1")                                                   # a retry drops it
    assert list(store.acks_of({"job": ["a1", "sw_1"]})) == [("job", "sw_1")]
    _batch(store, lease, "b1", status="processing", scope="b")
    store.commit_batch(lease, "b1", {}, {"push": ("dest", [{"a": 1}])})
    store.mark_events_in_flight(lease, "b1", "push", [0])
    assert store.batch_problem("job", "b1", "committed") == "held"
    store.ack("job", [("b1", "held", "b")], note=None, acked_by="me@h")
    store.settle_in_flight_events(lease, "b1", None, resend=False)                   # so does a skip (or resend)
    assert store.acks_of({"job": ["b1"]}) == {}
    store.record_batch(lease, "b1", "abandoned", {})
    store.ack("job", [("b1", "failed", "b")], note=None, acked_by="me@h")
    future = datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1)
    assert store.purge_batches("job", future) == 1 and store.acks_of({"job": ["b1"]}) == {}   # purged with it
    now = datetime.datetime.now(datetime.UTC)
    store.record_run("job", "sw_1", {"started_at": now, "finished_at": now, "status": "failed"})
    assert store.purge_runs("job", future) == 1 and store.list_acks() == []
    with pytest.raises(ValueError, match="ack kind 'lost'"):
        store.ack("job", [("a1", "lost", "a")], note=None, acked_by="me@h")
    store.ack("job", [("a1", "failed", "a")], note=None, acked_by="me@h")
    assert store.unack("job", ["a1", "nope"]) == 1 and store.unack("job") == 0


def test_a_purge_deletes_batches_a_chunk_per_transaction(store):
    lease = store.acquire_lease("job", "w", 300)
    for batch_id in ("b1", "b2", "b3"):
        _batch(store, lease, batch_id, status="processing")
        store.commit_batch(lease, batch_id, {}, {"push": ("dest", [{"a": 1}])})
        for status in ("acked", "completed"):
            store.record_batch(lease, batch_id, status, {})
    future = datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1)
    assert store.purge_batches("job", future, chunk=2) == 3
    assert [store.get_batch("job", batch_id) for batch_id in ("b1", "b2", "b3")] == [None, None, None]
    assert store.list_events("job", "b3") == []


def test_a_purge_deletes_every_outbox_row_of_its_batches(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", status="processing")
    store.commit_batch(lease, "b1", {}, {"push": ("dest", [{"a": 1}, {"a": 2}])})
    store.record_event_outcomes(lease, "b1", "push", [(0, "applied", {"id": 1}, None, None),
                                                      (1, "failed", None, "REJECTED", "no")])
    for status in ("acked", "completed"):
        store.record_batch(lease, "b1", status, {})
    assert store.purge_batches("job", datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1)) == 1
    assert store.list_events("job", "b1") == []


def test_a_purge_keeps_a_scopes_latest_completed_batch_while_it_carries_bookmarks(store):
    lease = store.acquire_lease("job", "w", 300, tokens=["scope:a", "scope:b"])
    for batch_id, scope, carry in (("a1", "a", {"since": 1}), ("a2", "a", {"since": 2}), ("b1", "b", {})):
        _batch(store, lease, batch_id, scope=scope)
        _complete(store, lease, batch_id, {"carry": carry})
    later = datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1)
    assert store.purge_batches("job", later) == 2                       # a1, and b1: it carries nothing
    assert store.find_latest_completed_batch("job", "a")["manifest"]["carry"] == {"since": 2}
    assert store.get_batch("job", "b1") is None


def test_retry_puts_only_the_failed_apply_rows_of_the_resent_outputs_back_to_pending(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", status="processing")
    store.commit_batch(lease, "b1", {}, {"push": ("dest", [{"a": n} for n in range(4)]), "log": ("dest", [{"a": 9}])})
    store.mark_events_in_flight(lease, "b1", "push", [0, 1, 2])
    store.record_event_outcomes(lease, "b1", "push", [(0, "applied", {"id": 1}, None, None),
                                                      (1, "failed", None, "REJECTED", "no")])
    store.settle_in_flight_events(lease, "b1", "push", resend=False)     # row 2: skipped, UNKNOWN_OUTCOME
    store.mark_events_in_flight(lease, "b1", "push", [3])
    store.mark_events_in_flight(lease, "b1", "log", [0])
    store.record_event_outcomes(lease, "b1", "log", [(0, "failed", None, "REJECTED", "no")])
    for status in ("acked", "failed"):
        store.record_batch(lease, "b1", status, {}, error="rejected")
    assert store.retry_batch(lease, "b1", resend=["push"]) == "acked"
    assert [(row["output_name"], row["event_sequence"], row["status"], row["attempts"], row["error_code"])
            for row in store.list_events("job", "b1")] == [
        ("log", 0, "failed", 1, "REJECTED"), ("push", 0, "applied", 1, None), ("push", 1, "pending", 1, "REJECTED"),
        ("push", 2, "failed", 1, "UNKNOWN_OUTCOME"), ("push", 3, "in_flight", 1, None)]
    store.record_batch(lease, "b1", "failed", {}, error="rejected")
    store.retry_batch(lease, "b1")                                       # no outputs named: every output's
    assert [(row["output_name"], row["event_sequence"]) for row in store.list_pending_events("job")] == [
        ("log", 0), ("push", 1), ("push", 3)]


def test_receipt_and_manifest_are_saved_together(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", "processing")
    receipt = WriteReceipt("out", "db.table", 3, version=7, files=("a.csv",))
    store.record_receipt(lease, "b1", receipt, {"pinned": {"ingest:s": [1]}})
    assert WriteReceipt.from_dict(store.get_receipts("job", "b1")["out"]) == receipt
    assert store.get_batch("job", "b1")["manifest"] == {"pinned": {"ingest:s": [1]}}


def test_commit_writes_the_outbox_in_the_same_transaction(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", "processing")
    with pytest.raises(StateError):
        store.commit_batch(lease, "b1", {}, {"events": (None, [{"a": 1}])})
    assert store.get_batch("job", "b1")["status"] == "processing"
    store.commit_batch(lease, "b1", {"m": 1}, {"events": ("topic-a", [{"a": 1}, {"a": 2}])})
    assert store.get_batch("job", "b1")["status"] == "committed"
    pending = store.list_pending_events("job")
    assert [(e["destination"], e["event_sequence"], e["payload"]) for e in pending] == [
        ("topic-a", 0, {"a": 1}), ("topic-a", 1, {"a": 2})]
    store.mark_events_sent(lease, "b1", "events", [0, 1])
    assert store.list_pending_events("job") == []
    assert [e["payload"] for e in store.list_events("job", "b1", payloads=True)] == [{"a": 1}, {"a": 2}]
    assert "payload" not in store.list_events("job", "b1")[0]


def test_job_key_is_unique_per_job(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", job_key="2026-11-01")
    assert store.find_batch_by_job_key("job", "2026-11-01")["batch_id"] == "b1"
    assert store.find_batch_by_job_key("job", "other") is None
    with pytest.raises(JobKeyTakenError, match="job key '2026-11-01' is held by batch b1"):
        _batch(store, lease, "b2", job_key="2026-11-01")
    assert [b["batch_id"] for b in store.list_incomplete_batches("job")] == ["b1"]


def _counted(store, monkeypatch):
    """The SQL texts the store runs from now on."""
    statements, run = [], store._x
    monkeypatch.setattr(store, "_x", lambda conn, text, args=(): statements.append(text) or run(conn, text, args))
    return statements


def test_many_outbox_rows_take_a_statement_per_chunk_of_rows(store, monkeypatch):
    monkeypatch.setattr(store._dialect, "max_parameters", 40)     # 6 rows an INSERT, 7 outcomes an UPDATE
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", status="processing")
    statements = _counted(store, monkeypatch)
    store.commit_batch(lease, "b1", {}, {"push": ("dest", [{"n": n, "note": "it's 100% \u2713"} for n in range(50)])})
    assert sum(text.startswith("INSERT INTO {sw_events}") for text in statements) == 9
    del statements[:]
    store.mark_events_in_flight(lease, "b1", "push", range(50))
    assert sum(text.startswith("UPDATE {sw_events}") for text in statements) == 2    # 37 sequences a statement
    outcomes = [(n, "failed", None, "INVALID_X", "bad 'value' 100% \u2713") if n % 3 == 0 else
                (n, "applied", {"id": n, "note": "it's 100% \u2713", "nested": {"a": [1, None]}}, None, None)
                for n in range(50)]
    del statements[:]
    store.record_event_outcomes(lease, "b1", "push", outcomes)
    per_row = isinstance(store._dialect, SqliteDialect)       # SQLite updates outcomes a row at a time (in-process)
    assert sum(text.startswith("UPDATE") for text in statements) == (50 if per_row else 8)
    assert [(row["event_sequence"], row["status"], row["attempts"], row["result"], row["error_code"],
             row["error_message"]) for row in store.list_events("job", "b1")] == [
        (n, status, 1, result, code, message) for n, status, result, code, message in outcomes]


def test_large_outbox_rows_take_a_statement_per_chunk_of_bytes(store, monkeypatch):
    monkeypatch.setattr(store._dialect, "max_statement_bytes", 5000)       # about 2 payloads of 2 KB a statement
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", status="processing")
    statements = _counted(store, monkeypatch)
    payloads = [{"n": n, "blob": "x" * 2000} for n in range(7)] + [{"n": 7, "blob": "y" * 9000}]   # one past it
    store.commit_batch(lease, "b1", {}, {"push": ("dest", payloads)})
    assert sum(text.startswith("INSERT INTO {sw_events}") for text in statements) == 5
    assert [event["payload"] for event in store.list_pending_events("job")] == payloads


@pytest.mark.parametrize("status", ["applied", "failed"])
def test_a_chunk_of_outcomes_may_leave_a_column_all_null(store, status):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", status="processing")
    store.commit_batch(lease, "b1", {}, {"push": ("dest", [{"n": n} for n in range(3)])})
    store.mark_events_in_flight(lease, "b1", "push", range(3))
    outcomes = [(n, "applied", {"id": n}, None, None) if status == "applied" else
                (n, "failed", None, "INVALID_X", "bad") for n in range(3)]
    store.record_event_outcomes(lease, "b1", "push", outcomes)
    assert [(row["status"], row["result"], row["error_code"], row["error_message"])
            for row in store.list_events("job", "b1")] == [outcome[1:] for outcome in outcomes]


def test_committing_a_batch_again_keeps_its_outbox_rows(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", status="processing")
    store.commit_batch(lease, "b1", {}, {"push": ("dest", [{"a": 1}, {"a": 2}])})
    store.record_event_outcomes(lease, "b1", "push", [(0, "applied", {"id": 1}, None, None)])
    store.commit_batch(lease, "b1", {}, {"push": ("dest", [{"a": 9}, {"a": 9}, {"a": 9}])})    # a replay
    assert [(row["event_sequence"], row["status"], row["result"]) for row in store.list_events("job", "b1")] == [
        (0, "applied", {"id": 1}), (1, "pending", None), (2, "pending", None)]
    assert [event["payload"] for event in store.list_pending_events("job")] == [{"a": 2}, {"a": 9}]


def test_the_last_signature_of_a_prefix_in_one_commit_wins(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", "processing")
    store.commit_batch(lease, "b1", {}, {}, [("s3://a/", "h1", "a"), ("s3://a/", "h2", "a,b")])
    assert store.get_schema_signatures("job") == {"s3://a/": "h2"}


def test_schema_signatures_are_replaced_per_prefix(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", "processing")
    _batch(store, lease, "b2", "processing")
    store.commit_batch(lease, "b1", {}, {}, [("s3://a/", "h1", "a,b"), ("s3://b/", "h2", "c")])
    store.commit_batch(lease, "b2", {}, {}, [("s3://a/", "h3", "a,b,c")])
    assert store.get_schema_signatures("job") == {"s3://a/": "h3", "s3://b/": "h2"}


# --- failure injection (SQLite underneath) -------------------------------------------------------------------

class _Flaky:
    """A DB-API connection whose commit, rollback or close fails on demand."""

    def __init__(self, conn, fail):
        self._conn, self._fail = conn, fail

    def execute(self, *args):
        return self._conn.execute(*args)

    def _call(self, name):
        if name in self._fail:
            getattr(self._conn, name)()
            raise sqlite3.OperationalError("%s failed" % name)
        getattr(self._conn, name)()

    def commit(self):
        self._call("commit")

    def rollback(self):
        self._call("rollback")

    def close(self):
        self._call("close")


def _flaky_store(tmp_path, fail):
    path = str(tmp_path / "flaky.db")
    open_sqlite(path).initialize()
    return SqlStateStore(lambda: _Flaky(sqlite3.connect(path, isolation_level=None), fail), SqliteDialect())


def test_a_failed_commit_propagates(tmp_path):
    with pytest.raises(sqlite3.OperationalError, match="commit failed"):
        _flaky_store(tmp_path, {"commit"}).acquire_lease("job", "w", 300)


def test_rollback_and_close_failures_keep_the_original_error(tmp_path):
    store = _flaky_store(tmp_path, {"rollback", "close"})
    lease = open_sqlite(str(tmp_path / "flaky.db")).acquire_lease("job", "w", 300)
    with pytest.raises(StateError, match="a new batch starts as received or processing"):
        store.record_batch(lease, "b1", "completed", {})


def test_a_close_failure_after_a_successful_commit_is_reported(tmp_path):
    with pytest.raises(sqlite3.OperationalError, match="close failed"):
        _flaky_store(tmp_path, {"close"}).acquire_lease("job", "w", 300)
    assert open_sqlite(str(tmp_path / "flaky.db")).get_lease("job")["epoch"] == 1


def test_migrations_log_the_database_they_change_and_never_its_password(tmp_path, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.jobs.state.migrations")
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    lines = [record.getMessage() for record in caplog.records]
    target = "sqlite file %s" % (tmp_path / "state.db")
    assert lines[0] == "applying 1 state migration(s) to %s: 0001_initial_schema" % target
    assert lines[1].startswith("state migration 0001_initial_schema (version 1) applied to %s in " % target)
    assert lines[1].endswith("store id %s" % store.store_identity())
    assert caplog.records[1].database == target and caplog.records[1].duration_ms >= 0
    described = describe_url("postgresql://sw:s3cr3t@db.internal:5432/etl?sslpassword=hush&schema=x", "postgres",
                             schema="sw_ops")
    assert described == "postgres sw@db.internal:5432/etl, schema sw_ops"
    assert describe_connection("ops", "mysql", {"host": "h", "port": 3306, "database": "shop", "user": "app",
                                                "password": "s3cr3t"}) == "mysql connection 'ops' (app@h:3306/shop)"


def test_a_sqlite_state_file_in_a_missing_folder_is_a_clear_state_error(tmp_path):
    with pytest.raises(StateError, match="its folder %s does not exist" % (tmp_path / "missing")):
        open_sqlite(str(tmp_path / "missing" / "state.db")).initialize()


def test_an_in_memory_sqlite_store_keeps_its_tables_across_operations_and_threads():
    store = open_sqlite(":memory:")
    store.initialize()
    assert store.check_schema() and store.list_incomplete_batches("job") == []
    store.acquire_lease("job", "owner", 60)
    errors = []
    thread = threading.Thread(target=lambda: errors.extend(
        [] if store.renew_owner("job", "owner", 60) else ["renewal returned nothing"]))   # the run's heartbeat
    thread.start()
    thread.join()
    assert errors == [] and store.get_lease("job")["owner_id"] == "owner"


def test_sqlite_tables_use_the_prefix_and_named_constraints(tmp_path):
    path = str(tmp_path / "named.db")
    open_sqlite(path).initialize()
    with sqlite3.connect(path) as conn:
        found = dict(conn.execute("SELECT name, sql FROM sqlite_master WHERE type = 'table'").fetchall())
    assert set(found) == {"sw_" + t for t in ("leases", "jobs", "job_keys", "sequences", "receipts", "events",
                                              "signatures", "requests", "migrations", "cache", "cache_parts", "runs",
                                              "run_failures", "run_logs", "job_acks")}
    assert "CONSTRAINT uq_sw_jobs__name_scope_key UNIQUE (job_name, scope, job_key)" in found["sw_jobs"]


def test_postgres_uses_a_schema_and_named_constraints(pg_schema):
    psycopg = pytest.importorskip("psycopg")
    store = open_store(lambda: psycopg.connect(PG_DSN), "postgres", schema=pg_schema)
    store.initialize()
    with psycopg.connect(PG_DSN) as conn:
        names = {r[0] for r in conn.execute(
            "SELECT conname FROM pg_constraint c JOIN pg_namespace n ON n.oid = c.connamespace WHERE n.nspname = %s",
            (pg_schema,)).fetchall()}
        types = dict(conn.execute("SELECT column_name, data_type FROM information_schema.columns WHERE "
                                  "table_schema = %s AND table_name = 'sw_jobs'", (pg_schema,)).fetchall())
    assert {"pk_sw_jobs", "uq_sw_jobs__name_scope_key", "pk_sw_receipts", "pk_sw_events", "pk_sw_leases"} <= names
    assert types["checkpoint"] in ("json", "jsonb") and types["updated_at"] == "timestamp with time zone"


def test_multi_resource_leases_disjoint_tokens_can_run_concurrently(store):
    # Job 1 acquires accounts 1-5 for client xyz
    tokens_1 = ["client:xyz/acc:%d" % i for i in range(1, 6)]
    lease_1 = store.acquire_lease("ads_sync", "worker-1", 300, tokens=tokens_1)
    assert set(lease_1.tokens) == set(tokens_1)
    assert lease_1.pruned_tokens == ()

    # Job 2 acquires accounts 6-10 for client xyz concurrently (no conflict!)
    tokens_2 = ["client:xyz/acc:%d" % i for i in range(6, 11)]
    lease_2 = store.acquire_lease("ads_sync", "worker-2", 300, tokens=tokens_2)
    assert set(lease_2.tokens) == set(tokens_2)
    assert lease_2.pruned_tokens == ()

    # Verify both leases are active
    for t in tokens_1:
        assert store.get_lease("ads_sync", token=t)["owner_id"] == "worker-1"
    for t in tokens_2:
        assert store.get_lease("ads_sync", token=t)["owner_id"] == "worker-2"

    store.release_lease(lease_1)
    store.release_lease(lease_2)


def test_multi_resource_leases_overlapping_tokens_fail_policy(store):
    tokens_1 = ["client:xyz/acc:%d" % i for i in range(1, 6)]
    lease_1 = store.acquire_lease("ads_sync", "worker-1", 300, tokens=tokens_1)

    # Job 2 tries accounts 3, 4, 6, 7 (3 and 4 are held by worker-1)
    tokens_2 = ["client:xyz/acc:%d" % i for i in (3, 4, 6, 7)]
    with pytest.raises(LeaseHeldError) as exc_info:
        store.acquire_lease("ads_sync", "worker-2", 300, tokens=tokens_2, policy="fail")
    assert "client:xyz/acc:3" in str(exc_info.value)
    assert "client:xyz/acc:4" in str(exc_info.value)
    assert "client:xyz/acc:3" in exc_info.value.conflicts
    assert "client:xyz/acc:4" in exc_info.value.conflicts

    store.release_lease(lease_1)


def test_multi_resource_leases_prune_policy_prunes_held_and_acquires_available(store):
    tokens_1 = ["client:xyz/acc:%d" % i for i in range(1, 6)]
    lease_1 = store.acquire_lease("ads_sync", "worker-1", 300, tokens=tokens_1)

    # Job 2 runs with prune: 3 and 4 held, 6 and 7 free
    tokens_2 = ["client:xyz/acc:%d" % i for i in (3, 4, 6, 7)]
    lease_2 = store.acquire_lease("ads_sync", "worker-2", 300, tokens=["scope:b"], optional=tokens_2, policy="prune")
    assert set(lease_2.tokens) == {"scope:b", "client:xyz/acc:6", "client:xyz/acc:7"}
    assert set(lease_2.pruned_tokens) == {"client:xyz/acc:3", "client:xyz/acc:4"}

    # Job 3 runs with prune when ALL tokens are held
    lease_3 = store.acquire_lease("ads_sync", "worker-3", 300, tokens=["scope:c"],
                                  optional=["client:xyz/acc:1", "client:xyz/acc:2"], policy="prune")
    assert lease_3.tokens == ("scope:c",)
    assert set(lease_3.pruned_tokens) == {"client:xyz/acc:1", "client:xyz/acc:2"}

    # a needed token held (the scope's): nothing is taken, the run is skipped
    lease_4 = store.acquire_lease("ads_sync", "worker-4", 300, tokens=["scope:b"], optional=["client:xyz/acc:9"],
                                  policy="prune")
    assert (lease_4.epoch, lease_4.tokens) == (0, ())
    assert store.get_lease("ads_sync", "client:xyz/acc:9") is None       # nothing was taken

    store.release_lease(lease_1)
    store.release_lease(lease_2)


def test_multi_resource_leases_wait_policy_waits_and_acquires_on_release(store):
    tokens_1 = ["client:xyz/acc:1", "client:xyz/acc:2"]
    lease_1 = store.acquire_lease("ads_sync", "worker-1", 1, tokens=tokens_1)

    # In another thread or after release/expiry, wait policy succeeds
    store.release_lease(lease_1)
    lease_2 = store.acquire_lease("ads_sync", "worker-2", 300, tokens=["client:xyz/acc:2", "client:xyz/acc:3"],
                                  policy="wait", timeout=1.0)
    assert set(lease_2.tokens) == {"client:xyz/acc:2", "client:xyz/acc:3"}
    store.release_lease(lease_2)



# --- scopes, sequences, metrics ------------------------------------------------------------------------------

def _complete(store, lease, batch_id, manifest=None):
    for status in ("processing", "committed", "acked", "completed"):
        store.record_batch(lease, batch_id, status, manifest or {})


def test_history_is_kept_per_scope(store):
    a = store.acquire_lease("job", "w1", 300, tokens=["scope:a"])
    b = store.acquire_lease("job", "w2", 300, tokens=["scope:b"])        # scopes run side by side
    first, second = _batch(store, a, "a1", scope="a", job_key="k"), _batch(store, b, "b1", scope="b", job_key="k")
    assert second == first + 1                     # numbers are the job's (rising in every scope); keys are per scope
    store.record_batch(a, "a1", "processing", {})
    store.record_batch(a, "a1", "failed", {}, error="boom")
    assert [x["batch_id"] for x in store.list_incomplete_batches("job", "a")] == ["a1"]
    assert [x["batch_id"] for x in store.list_incomplete_batches("job", "b")] == ["b1"]
    assert store.list_incomplete_batches("job") == []
    assert store.find_batch_by_job_key("job", "k", "b")["batch_id"] == "b1"
    _complete(store, b, "b1", {"carry": {"x": 1}})
    assert store.find_latest_completed_batch("job", "b")["manifest"] == {"carry": {"x": 1}}
    assert store.find_latest_completed_batch("job", "a") is None
    assert {x["batch_id"]: x["scope"] for x in store.list_batches("job")} == {"a1": "a", "b1": "b"}
    assert [x["batch_id"] for x in store.list_batches("job", scope="a")] == ["a1"]


def test_batches_are_found_across_jobs_by_job_id_status_or_run_request_id(store):
    """find_batches (`streamwright state jobs|job --url`): no job name needed; the request id is read from JSON."""
    a = store.acquire_lease("orders", "w1", 300, tokens=["scope:a"])
    b = store.acquire_lease("refunds", "w2", 300, tokens=["scope:b"])
    _batch(store, a, "orders-1", "processing", scope="a", engine_metadata={"request_id": "sw_run1"})
    _batch(store, b, "refunds-1", scope="b", engine_metadata={"request_id": "sw_run1"})   # one run, two jobs
    _batch(store, a, "orders-2", scope="a", engine_metadata={"request_id": "sw_run2"})
    store.record_batch(a, "orders-2", "failed", {}, error="boom")
    found = store.find_batches(request_id="sw_run1")
    assert sorted((x["job_name"], x["batch_id"]) for x in found) == [("orders", "orders-1"), ("refunds", "refunds-1")]
    assert [x["batch_id"] for x in store.find_batches(batch_id="orders-2")] == ["orders-2"]
    assert [x["batch_id"] for x in store.find_batches(status="failed")] == ["orders-2"]
    assert [x["batch_id"] for x in store.find_batches(job_name="orders", limit=1)] == ["orders-2"]   # newest first
    assert store.find_batches(request_id="sw_none") == []
    store.commit_batch(a, "orders-1", {}, {"out": ("topic", [{"n": 1}, {"n": 2}])})
    assert store.count_events("orders", ["orders-1", "orders-2"]) == {"orders-1": {"pending": 2}}
    assert store.count_events("orders", []) == {}

def test_forgetting_a_job_key_frees_it_for_a_new_batch_of_its_scope(store):
    lease = store.acquire_lease("job", "w", 300, tokens=["scope:a"])
    _batch(store, lease, "a1", scope="a", job_key="k")
    with pytest.raises(StateError, match=r"unfinished batch: a1 \(received\)"):
        store.forget_job_key(lease, "k", "a")
    _complete(store, lease, "a1")
    assert store.forget_job_key(lease, "k", "b") == []
    assert store.forget_job_key(lease, "k", "a") == ["a1"]
    assert store.find_batch_by_job_key("job", "k", "a") is None and store.get_batch("job", "a1")["job_key"] is None
    _batch(store, lease, "a2", scope="a", job_key="k")                  # the key runs again
    assert store.find_batch_by_job_key("job", "k", "a")["batch_id"] == "a2"


def test_the_call_cache_claims_fences_fills_switches_and_keeps_the_previous_generation(store):
    def claim(owner):
        return store.cache_claim("job", "k1", step="calls", label="svc.search", owner=owner, claim_seconds=300)

    assert store.cache_entry("job", "k1") is None
    assert claim("a") == 1 and claim("b") is None                        # one claim at a time
    store.cache_put_part("job", "k1", 1, 0, blob=b"\x00part-0", count=2, claim_seconds=300)
    store.cache_put_part("job", "k1", 1, 1, blob=b"part-1", count=1, claim_seconds=300)
    assert store.cache_switch("job", "k1", 1, ttl_seconds=3600, records=3, parts=2, stored_bytes=13)
    entry = store.cache_entry("job", "k1")
    assert (entry["generation"], entry["record_count"], entry["part_count"], entry["fresh"]) == (1, 3, 2, True)
    assert store.cache_part("job", "k1", 1, 0) == b"\x00part-0" and store.cache_part("job", "k1", 1, 2) is None
    assert claim("b") is None                                            # fresh: nothing to refresh
    assert store.cache_switch("job", "k1", 1, ttl_seconds=0, records=3, parts=2, stored_bytes=13)   # now expired
    entry = store.cache_entry("job", "k1", stale_seconds=3600)
    assert not entry["fresh"] and entry["usable"] and not store.cache_entry("job", "k1")["usable"]
    assert claim("b") == 2 and claim("c") is None
    store.cache_put_part("job", "k1", 2, 0, blob=b"new", count=1, claim_seconds=300)
    store.cache_release("job", "k1", 2)                                  # a failed refresh: its parts go
    assert store.cache_part("job", "k1", 2, 0) is None and store.cache_part("job", "k1", 1, 0) == b"\x00part-0"
    assert claim("c") == 3                                               # the claim is free again
    assert not store.cache_switch("job", "k1", 2, ttl_seconds=60, records=1, parts=1, stored_bytes=3)  # fenced
    store.cache_put_part("job", "k1", 3, 0, blob=b"third", count=1, claim_seconds=300)
    assert store.cache_switch("job", "k1", 3, ttl_seconds=60, records=1, parts=1, stored_bytes=5)
    assert store.cache_part("job", "k1", 1, 0) == b"\x00part-0"          # the previous generation stays for readers
    assert claim("d") is None
    assert [(e["step"], e["label"], e["generation"]) for e in store.cache_list("job")] == [("calls", "svc.search", 3)]
    store.cache_claim("job", "k2", step="other", label=None, owner="e", claim_seconds=300)
    assert store.cache_clear("job", "other") == 1 and [e["cache_key"] for e in store.cache_list()] == ["k1"]
    assert store.cache_claim("job", "k3", step="s", label=None, owner="f", claim_seconds=300) == 1   # under way
    store.cache_put_part("job", "k3", 1, 0, blob=b"filling", count=1, claim_seconds=300)
    assert store.cache_claim("job", "k4", step="s", label=None, owner="g", claim_seconds=0) == 1     # lapses
    time.sleep(0.01)
    future = datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1)
    assert store.cache_purge("job", future) == 2 and [e["cache_key"] for e in store.cache_list("job")] == ["k3"]
    assert store.cache_part("job", "k1", 1, 0) is None and store.cache_part("job", "k3", 1, 0) == b"filling"


def test_the_outbox_is_relayed_per_scope(store):
    a = store.acquire_lease("job", "w1", 300, tokens=["scope:a"])
    _batch(store, a, "a1", "processing", scope="a")
    store.commit_batch(a, "a1", {}, {"out": ("topic", [{"n": 1}])})
    assert [e["batch_id"] for e in store.list_pending_events("job", "a")] == ["a1"]
    assert store.list_pending_events("job", "b") == []


def test_a_completed_batch_records_its_rows_and_duration(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", "processing")
    store.record_receipt(lease, "b1", WriteReceipt("one", "t1", 3))
    store.record_receipt(lease, "b1", WriteReceipt("two", "t2", 4))
    store.record_receipt(lease, "b1", WriteReceipt("two", "t2", 5))      # a rewrite replaces its receipt
    for status in ("committed", "acked"):
        store.record_batch(lease, "b1", status, {})
    assert store.get_batch("job", "b1")["finished_at"] is None
    store.record_batch(lease, "b1", "completed", {})
    batch = store.get_batch("job", "b1")
    assert batch["rows_written"] == 8
    assert batch["finished_at"] is not None and batch["duration_ms"] >= 0


def test_a_failed_batch_has_its_duration_a_retry_clears_it_and_giving_it_up_keeps_it(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", "processing")
    store.record_batch(lease, "b1", "failed", {}, error="boom")
    failed = store.get_batch("job", "b1")
    assert failed["finished_at"] is not None and failed["duration_ms"] >= 0
    store.retry_batch(lease, "b1")
    retried = store.get_batch("job", "b1")
    assert (retried["status"], retried["finished_at"], retried["duration_ms"]) == ("processing", None, None)
    store.record_batch(lease, "b1", "failed", {}, error="again")
    finished = store.get_batch("job", "b1")["finished_at"]
    store.record_batch(lease, "b1", "abandoned", {})
    assert store.get_batch("job", "b1")["finished_at"] == finished      # it ended when it failed


def test_a_batch_that_failed_before_failures_were_timed_shows_and_keeps_its_time_to_failure(store):
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "b1", "processing")
    store.record_batch(lease, "b1", "failed", {}, error="boom")
    began = datetime.datetime(2026, 11, 29, 2, 46, 46, tzinfo=datetime.UTC)
    store._run(lambda conn: store._x(conn, "UPDATE {sw_jobs} SET finished_at = NULL, duration_ms = NULL, "
                                           "started_at = ?, updated_at = ?", tuple(store._dialect.timestamp_parameter(
                                               began + datetime.timedelta(seconds=s)) for s in (0, 5))))
    assert store.get_batch("job", "b1")["duration_ms"] == 5000
    store.record_batch(lease, "b1", "abandoned", {})                   # given up hours later: still 5 s
    assert store.get_batch("job", "b1")["duration_ms"] == 5000


def test_a_skipped_run_is_recorded_without_a_lease(store):
    store.record_skipped("job", "job-skipped-1", {"batch_ts": "t"}, scope="a",
                         tokens={"accepted": [], "skipped": ["acct:1"]})
    batch = store.get_batch("job", "job-skipped-1")
    assert (batch["status"], batch["scope"], batch["tokens"]["skipped"]) == ("skipped", "a", ["acct:1"])
    assert batch["finished_at"] is not None
    assert store.list_incomplete_batches("job", "a") == []


def test_wait_backs_off_with_jitter_until_the_timeout(tmp_path):
    path = str(tmp_path / "wait.db")
    open_sqlite(path).initialize()
    pauses = []
    store = SqlStateStore(lambda: sqlite3.connect(path, isolation_level=None), SqliteDialect(),
                          sleep=pauses.append)
    store.acquire_lease("job", "w1", 300, tokens=["t"])
    with pytest.raises(LeaseHeldError, match="wait timed out"):
        store.acquire_lease("job", "w2", 300, tokens=["t"], policy="wait", timeout=0.3)
    assert pauses and all(0 < p <= 0.3 for p in pauses)
    assert len(pauses) > 1 or pauses[0] >= 0.1


def test_postgres_and_mysql_escape_percent_signs():
    for dialect in (PostgresDialect(), MySQLDialect()):
        sql = dialect.placeholders("SELECT '%' || ? FROM t WHERE e < " + dialect.expires_in("?"))
        assert "'%%'" in sql and "?" not in sql and sql.count("%s") == 2


def test_mysql_migration_lock_needs_one():
    dialect = MySQLDialect()
    assert dialect.migration_locked((1,))
    assert not dialect.migration_locked((0,)) and not dialect.migration_locked((None,))
    assert not dialect.migration_locked(None)


# --- the store before sw_* tables -----------------------------------------------------------------------------



def test_the_console_overview_reads_every_job_and_scope(store):
    since = datetime.datetime.now(datetime.UTC) - datetime.timedelta(minutes=5)
    a = store.acquire_lease("sync", "w", 300, tokens=["scope:a"])
    for batch_id in ("s1", "s2"):
        _batch(store, a, batch_id, "processing", scope="a")
        for status in ("committed", "acked", "completed"):
            store.record_batch(a, batch_id, status, {})
    _batch(store, a, "s3", "processing", scope="a")
    store.record_batch(a, "s3", "failed", {}, error="boom")
    b = store.acquire_lease("upload", "w", 300, tokens=["scope:b"])
    _batch(store, b, "u1", "processing", scope="b")
    store.commit_batch(b, "u1", {}, {"rows": ("topic", [{"n": 1}, {"n": 2}, {"n": 3}])})
    store.mark_events_in_flight(b, "u1", "rows", [1])
    store.mark_events_sent(b, "u1", "rows", [0])

    latest = {(row["job_name"], row["scope"]): row for row in store.latest_index()}
    assert {key: row["batch_id"] for key, row in latest.items()} == {("sync", "a"): "s3", ("upload", "b"): "u1"}
    assert latest[("sync", "a")]["status"] == "failed" and latest[("sync", "a")]["created_at"].endswith("Z")
    full = {batch["batch_id"]: batch for batch in store.batches_by_id("sync", ["s3", "s1"])}
    assert sorted(full) == ["s1", "s3"] and full["s3"]["error"] == "boom" and store.batches_by_id("sync", []) == []
    assert store.batch_counts(since) == {("sync", "a"): {"completed": 2, "failed": 1},
                                         ("upload", "b"): {"committed": 1}}
    assert store.batch_counts(since, ["upload"]) == {("upload", "b"): {"committed": 1}}       # a page's jobs only
    assert store.batch_counts(since + datetime.timedelta(hours=1)) == {}
    completed = store.last_completed()
    assert list(completed) == [("sync", "a")] and completed[("sync", "a")].endswith("Z")
    assert store.last_completed(["upload"]) == {} and store.last_completed([]) == {}
    assert store.unsettled_events() == {("upload", "b"): {"u1": {"pending": 1, "in_flight": 1}}}
    assert store.unsettled_events(["sync"]) == {}
    assert store.outbox_counts("upload", "u1") == {"rows": {"sent": 1, "in_flight": 1, "pending": 1}}
    assert store.batch_outbox("upload", "u1", ["in_flight", "pending"], 10) == [
        {"output": "rows", "row": 2, "status": "in_flight", "attempts": 1, "error_code": None, "error_message": None,
         "tag": None, "then": None},
        {"output": "rows", "row": 3, "status": "pending", "attempts": 0, "error_code": None, "error_message": None,
         "tag": None, "then": None}]
    assert [(lease["job_name"], lease["token"], lease["held"]) for lease in store.all_leases()] == [
        ("sync", "scope:a", True), ("upload", "scope:b", True)]
    picked = store.all_leases([("job", "starts_with", "UP"), ("holder", "not_equals", "nobody")])
    assert [(lease["job_name"], lease["token"]) for lease in picked] == [("upload", "scope:b")]


def test_rejected_rows_are_counted_in_the_newest_batches_alone(store):
    lease = store.acquire_lease("upload", "w", 300, tokens=["scope:a", "scope:b"])
    for batch_id, scope, outcomes in (("a1", "a", ["failed", "failed"]), ("a2", "a", ["applied", "failed"]),
                                      ("b1", "b", ["failed", "applied"]), ("b2", "b", ["applied", "applied"])):
        _batch(store, lease, batch_id, "processing", scope=scope)
        store.commit_batch(lease, batch_id, {}, {"push": ("dest", [{"n": 1}, {"n": 2}, {"n": 3}])})
        store.record_event_outcomes(lease, batch_id, "push", [(n, status, None, "REJECTED", "no")
                                                              for n, status in enumerate(outcomes)])
        store.mark_events_in_flight(lease, batch_id, "push", [2])
        store.settle_in_flight_events(lease, batch_id, "push", resend=False)   # row 3: skipped, not rejected
        for status in ("acked", "completed"):
            store.record_batch(lease, batch_id, status, {})
    assert store.rejected_rows() == {("upload", "a2"): 1}                 # a1's two are history; b2 has none
    assert store.rejected_rows(["sync"]) == {}
    tagged = store.acquire_lease("upload", "w", 300, tokens=["scope:c"])
    _batch(store, tagged, "c1", "processing", scope="c")
    store.commit_batch(tagged, "c1", {}, {"push": ("dest", [{"n": 1}, {"n": 2}, {"n": 3}])})
    store.record_event_outcomes(tagged, "c1", "push", [                    # as error rules tag them
        (0, "failed", {"tag": "too_old", "then": "ignore", "error": {"reason": "stale"}}, "EXPIRED", "old"),
        (1, "failed", {"tag": "bad_email", "then": "continue"}, "BAD", "no"), (2, "applied", {"id": 1}, None, None)])
    for status in ("acked", "completed"):
        store.record_batch(tagged, "c1", status, {})
    assert store.rejected_rows()[("upload", "c1")] == 1                    # the ignored row is a known error
    assert store.rejected_tags("upload", ["c1", "a2"]) == {
        "c1": {("too_old", "ignore"): 1, ("bad_email", "continue"): 1},
        "a2": {("unclassified", "continue"): 1}}                            # a row from before error rules
    assert store.batch_outbox("upload", "c1", ["failed"], 5)[0]["tag"] == "too_old"
    _batch(store, tagged, "c2", "processing", scope="c")
    store.commit_batch(tagged, "c2", {}, {"push": ("dest", [{"n": 1}])})
    store.record_batch(tagged, "c2", "failed", {}, error="stopped")
    store.record_batch(tagged, "c2", "abandoned", {})
    assert store.list_pending_events("upload", "c") == []                  # nothing of an abandoned batch is sent


def test_a_run_s_batches_made_or_resumed_and_their_outputs_rows_and_errors_are_read_by_its_request_id(store):
    lease = store.acquire_lease("feeds", "w", 300, tokens=["scope:a", "scope:b", "scope:c"])
    for batch_id, scope, run in (("a1", "a", "sw_run1"), ("b1", "b", "sw_run1"), ("c1", "c", "sw_old")):
        _batch(store, lease, batch_id, "processing", scope=scope, engine_metadata={"engine": "duckdb",
                                                                                   "request_id": run})
        store.record_receipt(lease, batch_id, WriteReceipt("lake", "out.csv", 2, files=("a.csv", "b.csv")), {})
        store.commit_batch(lease, batch_id, {}, {"push": ("dest", [{"n": 1}, {"n": 2}, {"n": 3}])})
    store.record_event_outcomes(lease, "a1", "push", [
        (0, "applied", {"id": 1}, None, None), (1, "failed", {"tag": "too_old", "then": "ignore"}, "EXPIRED", "old"),
        (2, "failed", None, "BAD", "no gclid")])
    store.record_event_outcomes(lease, "b1", "push", [(0, "failed", None, "BAD", "bad gclid"),
                                                      (1, "applied", {"id": 2}, None, None)])
    store.mark_events_in_flight(lease, "b1", "push", [2])
    store.record_batch(lease, "c1", "failed", {}, error="stopped")
    store.mark_batch_resumed(lease, "c1", "sw_run1")                     # run 1 retried run old's failed batch
    assert store.get_batch("feeds", "c1")["engine_metadata"] == {"engine": "duckdb", "request_id": "sw_old",
                                                                 "resumed_by": "sw_run1"}
    assert {b["batch_id"] for b in store.find_batches(job_name="feeds", request_id="sw_run1")} == {"a1", "b1", "c1"}
    chosen = {"run_id": "sw_run1"}
    assert [b["batch_id"] for b in store.insight_batches("feeds", status="failed", **chosen)] == ["c1"]
    assert len(store.insight_batches("feeds", limit=2, offset=2, **chosen)) == 1
    assert store.insight_counts("feeds", **chosen) == {"statuses": {"committed": 2, "failed": 1}, "rows_written": 6}
    assert store.insight_receipts("feeds", **chosen) == {"lake": {"rows": 6, "files": 6, "batches": 3}}
    assert store.insight_outbox("feeds", **chosen) == {"push": {"applied": 2, "failed": 3, "in_flight": 1,
                                                                "pending": 3}}
    rows = store.insight_rows("feeds", statuses=("failed", "in_flight"), **chosen)
    assert [(r["job_id"], r["row"], r["status"], r["tag"]) for r in rows] == [
        ("a1", 2, "failed", "too_old"), ("a1", 3, "failed", None), ("b1", 1, "failed", None),
        ("b1", 3, "in_flight", None)]
    assert store.insight_errors("feeds", **chosen) == [
        {"output": "push", "tag": "unclassified", "then": "continue", "error_code": "BAD", "rows": 2,
         "error_message": "no gclid", "job_id": "b1"},
        {"output": "push", "tag": "too_old", "then": "ignore", "error_code": "EXPIRED", "rows": 1,
         "error_message": "old", "job_id": "a1"}]
    assert store.insight_held("feeds", **chosen) == ["b1"]
    assert store.insight_counts("feeds", run_id="sw_old")["statuses"] == {"failed": 1}   # its maker sees it too
    later = datetime.datetime.now(datetime.UTC) + datetime.timedelta(minutes=1)
    assert store.insight_counts("feeds", since=later)["statuses"] == {}                  # a period's batches
    assert sum(store.insight_counts("feeds", until=later)["statuses"].values()) == 3


def test_run_stats_count_a_job_s_runs_and_runs_filter_by_part_of_the_name(store):
    started = datetime.datetime(2026, 11, 29, 6, 0, tzinfo=datetime.UTC)
    for job, run_id, seconds, status in (("google_ads.upload", "r1", 4, "succeeded"),
                                         ("google_ads.upload", "r2", 9, "failed"),
                                         ("meta_100%_sync", "r3", 1, "succeeded")):
        store.record_run(job, run_id, {"started_at": started, "status": status,
                                       "finished_at": started + datetime.timedelta(seconds=seconds)})
    assert store.run_stats("google_ads.upload") == {"statuses": {"succeeded": 1, "failed": 1},
                                                    "durations": [4000, 9000]}
    assert store.run_stats("google_ads.upload", since=started + datetime.timedelta(hours=1))["durations"] == []
    assert [r["run_id"] for r in store.list_runs(text="ADS.UP", sort="job", descending=False)] == ["r1", "r2"]
    assert store.count_runs(text="%") == 1 and store.count_runs(text="s_u") == 0        # wildcards are literal


def test_runs_meet_every_filter_condition_case_aside_with_no_error_as_empty_text(store):
    started = datetime.datetime(2026, 11, 29, 6, 0, tzinfo=datetime.UTC)
    for job, run_id, error in (("google_ads.upload", "sw_a1", "LookupFailedError: DB down"),
                               ("google_ads.upload", "sw_b2", None), ("meta_100%_sync", "sw_c3", "Timeout")):
        store.record_run(job, run_id, {"started_at": started, "finished_at": started,
                                       "status": "failed" if error else "succeeded", "error": error})
    found = lambda *conditions: sorted(r["run_id"] for r in store.list_runs(conditions=conditions))  # noqa: E731
    assert found(("job", "contains", "ADS.UP")) == ["sw_a1", "sw_b2"]
    assert found(("job", "contains", "100%")) == ["sw_c3"] and found(("job", "contains", "s_u")) == []    # literal
    assert found(("error", "not_contains", "lookup")) == ["sw_b2", "sw_c3"]       # no error: empty text
    assert found(("run", "equals", "SW_B2")) == ["sw_b2"]
    assert found(("run", "not_equals", "sw_b2")) == ["sw_a1", "sw_c3"]
    assert found(("job", "starts_with", "google"), ("error", "contains", "db")) == ["sw_a1"]
    assert store.count_runs(conditions=[("error", "contains", "o")]) == 2
    with pytest.raises(ValueError, match="fields job, run, error"):
        store.list_runs(conditions=[("caller", "equals", "x")])


def test_a_read_only_store_reads_while_a_job_holds_the_write_lock(tmp_path):
    writer = open_sqlite(str(tmp_path / "state.db"))
    writer.initialize()
    lease = writer.acquire_lease("job", "w", 300)
    _batch(writer, lease, "b1")
    held = sqlite3.connect(str(tmp_path / "state.db"), isolation_level=None)
    held.execute("BEGIN IMMEDIATE")                     # a running job's write transaction
    try:
        reader = open_url("sqlite:///%s" % (tmp_path / "state.db"), existing=True, read_only=True)
        assert [row["batch_id"] for row in reader.latest_index()] == ["b1"]            # no wait for the lock
        assert all(record["applied"] for record in reader.migrations().show())
    finally:
        held.execute("ROLLBACK")
        held.close()
    writer.release_lease(lease)
    path = tmp_path / "state.duckdb"
    store = open_url("duckdb:///%s" % path)
    store.initialize()
    lease = store.acquire_lease("job", "w", 300)
    _batch(store, lease, "d1")
    reader = open_url("duckdb:///%s" % path, existing=True, read_only=True)
    assert [row["batch_id"] for row in reader.latest_index()] == ["d1"]
    with pytest.raises(duckdb.Error, match=r"(?i)read-only"):
        reader.acquire_lease("other", "w", 300)


def test_a_runs_passes_share_its_rows_the_heartbeat_renews_them_and_release_deletes_them(store):
    first = store.acquire_lease("job", "run-1", 300, tokens=["scope:acct"])
    again = store.acquire_lease("job", "run-1", 300, tokens=["scope:acct", "client:x"])     # the same run: shared
    assert again.epoch_of("scope:acct") == first.epoch and again.epoch_of("client:x") == again.epoch > first.epoch
    store.check_lease(first)
    store.check_lease(again)
    assert store.renew_owner("job", "run-1", 600) == {"scope:acct", "client:x"}
    with pytest.raises(LeaseHeldError, match=r"client:x \(held by run-1 until "):
        store.acquire_lease("job", "run-2", 300, tokens=["client:x"])
    store.release_lease(again)
    assert store.list_leases("job") == []                         # a row lives while it is held
    with pytest.raises(StaleLeaseError):
        store.check_lease(first)


def test_leases_nest_by_name_so_a_client_run_and_account_runs_exclude_each_other(store):
    account = store.acquire_lease("job", "run-a", 300, tokens=["scope:client:1:site:3:acct:501"])
    with pytest.raises(LeaseHeldError,
                       match=r"scope:client:1:site:3 \(held via scope:client:1:site:3:acct:501 by run-a"):
        store.acquire_lease("job", "run-c", 300, tokens=["scope:client:1:site:3"])        # the client, above it
    sibling = store.acquire_lease("job", "run-b", 300, tokens=["scope:client:1:site:3:acct:502"])
    store.acquire_lease("job", "run-x", 300, tokens=["scope:client:1:site:31"])           # a name, not under it
    store.release_lease(account)
    store.release_lease(sibling)
    client = store.acquire_lease("job", "run-c", 300, tokens=["scope:client:1:site:3"])
    with pytest.raises(LeaseHeldError, match=r"held via scope:client:1:site:3 by run-c"):
        store.acquire_lease("job", "run-a", 300, tokens=["scope:client:1:site:3:acct:501:feed:f_1"])   # below it
    assert store.acquire_lease("job", "run-c", 300, tokens=["scope:client:1:site:3:acct:501"]).epoch   # its own run
    store.acquire_lease("job", "run-1", 300, tokens=["scope:aXb:z"])
    assert store.acquire_lease("job", "run-2", 300, tokens=["scope:a_b"]).epoch      # `_` is no wildcard
    store.release_lease(client)


def test_job_keys_are_claimed_once_finished_or_released_and_outlive_their_batch(store):
    lease = store.acquire_lease("job", "w", 300, tokens=["scope:a"])
    _batch(store, lease, "a1", scope="a", job_key="k1")
    _complete(store, lease, "a1", {"keep_job_keys": 3600})
    _batch(store, lease, "a2", scope="a", job_key="k2")
    store.record_batch(lease, "a2", "abandoned", {})                  # gave up having sent nothing
    _batch(store, lease, "a3", scope="a", job_key="k3", status="processing")
    store.commit_batch(lease, "a3", {}, {"out": ("topic", [{"n": 1}])})
    store.mark_events_in_flight(lease, "a3", "out", [0])                # a row went out
    store.record_batch(lease, "a3", "abandoned", {})
    keys = {key["job_key"]: (key["batch_id"], key["status"], key["keep_until"] is not None)
            for key in store.list_job_keys("job")}
    assert keys == {"k1": ("a1", "done", True), "k3": ("a3", "done", False)}        # k2 released
    assert store.get_batch("job", "a2")["job_key"] is None
    _batch(store, lease, "a4", scope="a", job_key="k2")                 # so its work runs again
    with pytest.raises(JobKeyTakenError, match="job key 'k1' is done by batch a1"):
        _batch(store, lease, "a5", scope="a", job_key="k1")
    later = datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1)
    assert store.purge_batches("job", later) == 3                       # a1, a2, a3: finished
    assert store.find_batch_by_job_key("job", "k1", "a") == {"batch_id": "a1", "job_key": "k1", "status": "done"}
    store._run(lambda conn: store._x(conn, "UPDATE {sw_job_keys} SET keep_until = {ago} WHERE job_key = 'k1'",
                                     (60,)))
    assert store.purge_job_keys("job") == 1 and store.find_batch_by_job_key("job", "k1", "a") is None
    other = store.acquire_lease("job", "w2", 300, tokens=["scope:b"])
    _batch(store, other, "b1", scope="b", job_key="once", key_scope="")    # unique in the whole job
    with pytest.raises(JobKeyTakenError, match="job key 'once' is held by batch b1"):
        _batch(store, lease, "a6", scope="a", job_key="once", key_scope="")
    _complete(store, other, "b1")
    assert store.forget_job_key(other, "once", "") == ["b1"]
    assert store.find_batch_by_job_key("job", "once") is None
