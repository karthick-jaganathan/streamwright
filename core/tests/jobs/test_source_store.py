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

"""`streamwright run` of a source with runtime.state (a jobs state store), `connections` and spec.lookups."""

import base64
import datetime
import gzip
import json
import os
import sqlite3
import urllib.parse

import pytest

from streamwright.core import cli
from streamwright.core.cli.commands.source_store import SourceStore
from streamwright.core.jobs.state import open_sqlite
from streamwright.core.jobs.state.url import open_url
from streamwright.core.sdk.testing import page_stream

PG_DSN = os.environ.get("STREAMWRIGHT_TEST_PG_DSN")
MYSQL_URL = os.environ.get("STREAMWRIGHT_TEST_MYSQL_URL")
ID = "SELECT (record->>'id')::BIGINT AS id FROM raw_items"


def _day(offset):
    return (datetime.datetime.now(datetime.UTC).date() + datetime.timedelta(days=offset)).isoformat()


def _source(api, state, **extra):
    """A source whose incremental stream asks /items once per day from 2 days ago, its bookmarks in `state`."""
    stream = page_stream("items", {"name": "raw_items", "operation": {"path": "/items",
                                                                      "params": {"day": "{{ window.start }}"}}},
                         ID, records={"path": "data"}, primary_key=["id"],
                         incremental={"cursor_field": "id", "start": "-2d", "window": "1d"})
    return dict({"kind": "source", "name": "demo", "http": {"base_url": api.url}, "runtime": {"state": state},
                 "streams": [stream]}, **extra)


def _write(tmp_path, source):
    path = tmp_path / "source.yaml"
    path.write_text(json.dumps(source))
    return path


def _run(capsys, *arguments):
    code = cli.main(["run", *(str(argument) for argument in arguments)])
    return code, capsys.readouterr().err


def _days(api):
    days = [request["params"]["day"] for request in api.calls("/items")]
    api.requests.clear()
    return days


@pytest.fixture
def items(api):
    api.routes[("GET", "/items")] = lambda request: (200, {"data": [{"id": 1}]})
    return api


def test_runs_resume_from_the_store_and_are_in_its_history(items, tmp_path, capsys):
    path = _write(tmp_path, _source(items, {"sqlite": "state.db", "apply_migrations": True}))
    assert _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out1"))[0] == 0
    assert _days(items) == [_day(-2), _day(-1), _day(0)]
    code, err = _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out2"))
    assert code == 0 and "it starts from the bookmarks of demo-00000001" in err
    assert _days(items) == [_day(0)]
    store = open_sqlite(str(tmp_path / "state.db"))
    assert [run["status"] for run in store.list_runs("demo")] == ["succeeded", "succeeded"]
    last = store.find_latest_completed_batch("demo")
    assert last["manifest"]["carry"]["bookmarks"] == {"bookmarks": {"items": {"{}": _day(-1)}}}
    assert store.get_receipts("demo", last["batch_id"])["items"]["rows"] == 1


def test_without_its_database_a_run_keeps_its_bookmarks_as_before(items, tmp_path, capsys):
    path = _write(tmp_path, _source(items, {"sqlite": "missing/state.db"}))
    code, err = _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out"))
    assert code == 0 and "is not there: the run keeps its bookmarks as without runtime.state" in err
    assert not (tmp_path / "missing").exists()
    assert json.loads((tmp_path / "out" / "state.json").read_text()) == {"bookmarks": {"items": {"{}": _day(-1)}}}


def test_a_run_is_busy_while_another_holds_its_scope(items, tmp_path, capsys):
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    store.acquire_lease("demo", "another-run", 300, tokens=("scope:account:7",))
    path = _write(tmp_path, _source(items, {"sqlite": "state.db", "scope": "account:{{ config.account }}"},
                                    spec={"config": {"account": {"type": "string"}}}))
    code, err = _run(capsys, path, "--set", "account=7", "--output", "jsonl:%s" % (tmp_path / "out"))
    assert code == 75 and "the run is busy" in err
    assert _days(items) == []
    assert [run["status"] for run in store.list_runs("demo")] == ["busy"]


def test_a_failed_run_is_recorded_and_the_next_resumes_from_the_last_completed(items, tmp_path, capsys):
    path = _write(tmp_path, _source(items, {"sqlite": "state.db", "apply_migrations": True}))
    assert _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out1"))[0] == 0
    items.routes[("GET", "/items")] = lambda request: (400, {"error": "no"})
    assert _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out2"))[0] == 1
    items.routes[("GET", "/items")] = lambda request: (200, {"data": [{"id": 1}]})
    _days(items)
    code, err = _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out3"))
    assert code == 0 and "abandoned batch demo-00000002 (failed)" in err
    assert _days(items) == [_day(0)]
    store = open_sqlite(str(tmp_path / "state.db"))
    assert [batch["status"] for batch in store.list_batches("demo")] == ["completed", "abandoned", "completed"]
    runs = store.list_runs("demo")
    assert [run["status"] for run in runs] == ["succeeded", "failed", "succeeded"]
    assert "400" in runs[1]["error_message"]


def test_a_run_that_stopped_after_saving_its_bookmarks_is_completed_by_the_next(items, tmp_path, capsys):
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    lease = store.acquire_lease("demo", "stopped-run", 300)
    manifest = {"batch_ts": "2026-01-01T00:00:00.000000Z", "carry": {"bookmarks": {"bookmarks": {
        "items": {"{}": _day(-1)}}}}}
    store.record_batch(lease, "demo-00000001", "received", manifest, batch_sequence=store.next_batch_sequence(lease))
    store.record_batch(lease, "demo-00000001", "processing", manifest)
    store.commit_batch(lease, "demo-00000001", manifest, {})
    store.release_lease(lease)
    path = _write(tmp_path, _source(items, {"sqlite": "state.db"}))
    code, err = _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out"))
    assert code == 0 and "completed batch demo-00000001: its run stopped after its output was written" in err
    assert _days(items) == [_day(0)]
    assert [batch["status"] for batch in store.list_batches("demo")] == ["completed", "completed"]


def test_a_run_that_lost_its_lease_writes_nothing_and_is_in_the_history(api, tmp_path, capsys):
    database = str(tmp_path / "state.db")

    def taken_over(request):                     # meanwhile the lease expired and another run took it
        thief = open_sqlite(database)
        thief.purge_leases("demo", datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=1))
        thief.acquire_lease("demo", "another-run", 300)
        return 200, {"data": [{"id": 1}]}

    api.routes[("GET", "/items")] = taken_over
    path = _write(tmp_path, _source(api, {"sqlite": "state.db", "apply_migrations": True}))
    code, _ = _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out"))
    assert code == 1
    assert not (tmp_path / "out").exists() or os.listdir(tmp_path / "out") == []
    assert [run["status"] for run in open_sqlite(database).list_runs("demo")] == ["failed"]


def test_a_run_that_stops_before_it_starts_is_recorded_where_its_inputs_say(items, tmp_path, capsys):
    source = _source(items, {"sqlite": "{{ config.database }}", "apply_migrations": True},
                     spec={"config": {"database": {"type": "string", "default": "state.db"}}})
    path = _write(tmp_path, source)
    assert _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out1"))[0] == 0
    assert _run(capsys, path, "--stream", "nope", "--output", "jsonl:%s" % (tmp_path / "out2"))[0] == 2
    runs = open_sqlite(str(tmp_path / "state.db")).list_runs("demo")
    assert sorted(run["status"] for run in runs) == ["failed", "succeeded"]
    assert "unknown stream(s): nope" in next(run for run in runs if run["status"] == "failed")["error_message"]


def test_a_state_file_starts_the_run_and_the_store_keeps_where_it_ends(items, tmp_path, capsys):
    path = _write(tmp_path, _source(items, {"sqlite": "state.db", "apply_migrations": True}))
    given = tmp_path / "given.json"
    given.write_text(json.dumps({"bookmarks": {"items": {"{}": _day(-2)}}}))
    code, err = _run(capsys, path, "--state", given, "--output", "jsonl:%s" % (tmp_path / "out"))
    assert code == 0 and "it starts from --state" in err
    assert _days(items) == [_day(-1), _day(0)]
    last = open_sqlite(str(tmp_path / "state.db")).find_latest_completed_batch("demo")
    assert last["manifest"]["carry"]["bookmarks"] == {"bookmarks": {"items": {"{}": _day(-1)}}}


def test_a_run_logs_its_start_and_end_and_keeps_its_own_log_as_a_jobs_run(items, tmp_path, capsys):
    path = _write(tmp_path, _source(items, {"sqlite": "state.db", "apply_migrations": True}))
    code, err = _run(capsys, path, "--log-dir", tmp_path / "logs", "--output", "jsonl:%s" % (tmp_path / "out"))
    assert code == 0
    for text in ("Starting at ", "Process PID is %d" % os.getpid(), "Running command ", "the run's log: ",
                 "Exit code 0", "Succeeded.", "Finished at ", "Execution time was "):
        assert text in err
    store = open_sqlite(str(tmp_path / "state.db"))
    (run,) = store.list_runs("demo")
    log = store.get_run_log("demo", run["run_id"])
    assert log["status"] == "complete" and log["path"].startswith(str(tmp_path / "logs"))
    with gzip.open(log["path"], "rt") as stream:
        messages = [json.loads(line)["message"] for line in stream]
    assert messages[0].startswith("Starting at ") and messages[-1].startswith("Execution time was ")
    assert any(message.startswith("stream 'items'") for message in messages)
    code, err = _run(capsys, path, "--log-dir", tmp_path / "logs", "--stream", "nope")   # it stops before it starts
    assert code == 2 and "Exit code 2" in err and "Failed." in err
    failed = next(found for found in store.list_runs("demo") if found["status"] == "failed")
    assert store.get_run_log("demo", failed["run_id"])["status"] == "complete"


def test_a_state_file_replaces_the_bookmarks_of_its_streams_only(api, tmp_path, capsys):
    api.routes[("GET", "/items")] = api.routes[("GET", "/others")] = lambda request: (200, {"data": [{"id": 1}]})
    source = _source(api, {"sqlite": "state.db", "apply_migrations": True})
    others = json.loads(json.dumps(source["streams"][0]).replace("items", "others"))
    source["streams"].append(others)
    path = _write(tmp_path, source)
    assert _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out1"))[0] == 0
    given = tmp_path / "given.json"
    given.write_text(json.dumps({"bookmarks": {"items": {"{}": _day(-2)}}}))
    api.requests.clear()
    code, err = _run(capsys, path, "--stream", "items", "--state", given, "--output", "jsonl:%s" % (tmp_path / "out2"))
    assert code == 0 and "it starts from --state over the bookmarks of demo-00000001" in err
    assert [request["path"] for request in api.requests] == ["/items", "/items"]
    last = open_sqlite(str(tmp_path / "state.db")).find_latest_completed_batch("demo")
    assert last["manifest"]["carry"]["bookmarks"]["bookmarks"] == {"items": {"{}": _day(-1)},
                                                                   "others": {"{}": _day(-1)}}


def test_bookmarks_that_cannot_be_saved_fail_the_run_and_the_next_starts_from_the_last_saved(items, tmp_path,
                                                                                              capsys, monkeypatch):
    path = _write(tmp_path, _source(items, {"sqlite": "state.db", "apply_migrations": True}))
    assert _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out1"))[0] == 0
    def full(self, state, outputs):
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr(SourceStore, "commit", full)
        code, err = _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out2"))
    assert code == 1 and "its bookmarks are not saved" in err
    _days(items)
    code, err = _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out3"))
    assert code == 0 and "abandoned batch demo-00000002 (failed)" in err
    assert _days(items) == [_day(0)]


def test_an_unexpected_error_before_the_run_is_redacted_and_recorded(api, tmp_path, capsys, monkeypatch):
    secret = "s3cret-value-1234"
    (tmp_path / "failing_lookup.py").write_text(
        "def token():\n    raise RuntimeError('cannot decrypt with %s')\n" % secret)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("STREAMWRIGHT_SECRET_KEY_PASSWORD", secret)
    source = _source(api, {"sqlite": "state.db", "apply_migrations": True},
                     spec={"secrets": {"token": {"type": "string", "lookup": {"from": "creds"}},
                                       "key_password": {"type": "string"}},
                           "lookups": {"creds": {"type": "function", "function": "failing_lookup:token"}}},
                     auth={"type": "bearer", "token": "{{ secrets.token }}"})
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    path = _write(tmp_path, source)
    code, err = _run(capsys, path, "--allow-lookup-exec", "--log-dir", tmp_path / "logs")
    assert code == 1 and "RuntimeError: cannot decrypt with ***" in err and secret not in err
    (run,) = store.list_runs("demo")
    assert run["status"] == "failed" and "***" in run["error_message"] and secret not in run["error_message"]
    with gzip.open(store.get_run_log("demo", run["run_id"])["path"], "rt") as stream:
        assert secret not in stream.read()


def test_a_store_holding_a_job_of_the_same_name_is_refused(items, tmp_path, capsys):
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    lease = store.acquire_lease("demo", "a-job", 300)
    store.record_batch(lease, "demo-00000001", "received", {"batch_ts": "2026-01-01T00:00:00.000000Z"},
                       batch_sequence=store.next_batch_sequence(lease), engine_metadata={"engine": "duckdb"})
    store.release_lease(lease)
    path = _write(tmp_path, _source(items, {"sqlite": "state.db"}))
    code, err = _run(capsys, path, "--output", "jsonl:%s" % (tmp_path / "out"))
    assert code == 1 and "holds the batches of a job named demo" in err
    assert _days(items) == [] and store.list_runs("demo") == []
    assert [batch["status"] for batch in store.list_batches("demo")] == ["received"]


def test_inputs_bound_to_lookups(api, tmp_path, capsys):
    token = "s3cret-token-from-the-db"
    admin = sqlite3.connect(str(tmp_path / "admin.db"))
    admin.execute("CREATE TABLE accounts (account TEXT, token_b64 TEXT)")
    admin.execute("INSERT INTO accounts VALUES ('7', ?)", (base64.b64encode(token.encode()).decode(),))
    admin.commit()
    admin.close()
    api.routes[("GET", "/items")] = lambda request: (200, {"data": [{"id": 1}]}) if request["headers"].get(
        "Authorization") == "Bearer " + token else (401, {"error": "who?"})
    creds = {"type": "database", "connection": "admin", "query": "SELECT token_b64 FROM accounts WHERE account = :a",
             "params": {"a": "{{ config.account }}"},
             "transforms": {"token": {"type": "builtin", "apply": "base64", "value": "{{ row.token_b64 }}"}}}
    source = _source(api, {"sqlite": "state.db"}, connections={"admin": {"provider": "sqlite", "path": "admin.db"}},
                     spec={"config": {"account": {"type": "string"}},
                           "secrets": {"token": {"type": "string", "lookup": {"from": "creds", "field": "token"}}},
                           "lookups": {"creds": creds}},
                     auth={"type": "bearer", "token": "{{ secrets.token }}"})
    del source["runtime"]
    path = _write(tmp_path, source)
    code, err = _run(capsys, path, "--set", "account=7", "--output", "jsonl:%s" % (tmp_path / "out"))
    assert code == 0 and token not in err
    creds["transforms"]["token"] = {"type": "command", "command": ["cat"], "stdin": "{{ row.token_b64 }}"}
    path = _write(tmp_path, source)
    code, err = _run(capsys, path, "--set", "account=7", "--output", "jsonl:%s" % (tmp_path / "out2"))
    assert code == 2 and "allow it with --allow-lookup-exec" in err


def _pg_connection(schema):
    parts = dict(part.split("=", 1) for part in PG_DSN.split())
    return {"provider": "postgres", "host": parts["host"], "port": int(parts["port"]), "database": parts["dbname"],
            "user": parts["user"], "password": "{{ secrets.state_password }}"}, parts["password"], schema, (
        "postgresql://%s:%s@%s:%s/%s" % (parts["user"], parts["password"], parts["host"], parts["port"],
                                         parts["dbname"]))


def _mysql_connection(database):
    parsed = urllib.parse.urlparse(MYSQL_URL)
    connection = {"provider": "mysql", "host": parsed.hostname, "port": parsed.port or 3306,
                  "database": parsed.path.lstrip("/"), "user": urllib.parse.unquote(parsed.username),
                  "password": "{{ secrets.state_password }}"}
    return connection, urllib.parse.unquote(parsed.password or ""), database, MYSQL_URL


@pytest.mark.parametrize("kind", ["postgres", "mysql"])
def test_runs_keep_their_bookmarks_on_a_database_connection(kind, items, tmp_path, capsys, request):
    if kind == "postgres":
        connection, password, schema, url = _pg_connection(request.getfixturevalue("pg_schema"))
    else:
        connection, password, schema, url = _mysql_connection(request.getfixturevalue("mysql_database"))
    secrets = tmp_path / "secrets.json"
    secrets.write_text(json.dumps({"state_password": password}))
    path = _write(tmp_path, _source(items, {"connection": "state_db", "schema": schema},
                                    connections={"state_db": connection},
                                    spec={"secrets": {"state_password": {"type": "string"}}}))
    code, err = _run(capsys, path, "--secrets", secrets, "--output", "jsonl:%s" % (tmp_path / "out1"))
    assert code == 1 and "migration" in err                  # a store with no tables: nothing is created unasked
    assert _run(capsys, path, "--secrets", secrets, "--apply-state-migrations",
                "--output", "jsonl:%s" % (tmp_path / "out2"))[0] == 0
    assert _days(items) == [_day(-2), _day(-1), _day(0)]
    assert _run(capsys, path, "--secrets", secrets, "--output", "jsonl:%s" % (tmp_path / "out3"))[0] == 0
    assert _days(items) == [_day(0)]
    store = open_url(url, schema=schema)
    assert [run["status"] for run in store.list_runs("demo")] == ["succeeded", "succeeded"]
