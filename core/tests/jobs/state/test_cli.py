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

"""`streamwright state ACTION --url URL`: the batch actions that change a batch, and the URL's database."""

import datetime
import getpass
import json
import sqlite3

import pytest

from streamwright.core.cli import main
from streamwright.core.jobs.state import SqlStateStore, open_sqlite
from streamwright.core.runtime import whoami


@pytest.fixture
def state(tmp_path):
    """A SQLite state database with batches: failed jobs a-00000001 and a-00000002, and b-00000001 (job id shared by
    job b's a-00000001 too) holding two in-flight rows of output push."""
    path = str(tmp_path / "state.db")
    store = open_sqlite(path)
    store.initialize()
    for job, batch_id in (("a", "a-00000001"), ("a", "a-00000002"), ("b", "a-00000001")):
        lease = store.acquire_lease(job, "w", 300)
        store.record_batch(lease, batch_id, "processing", {"pinned": {}},
                           batch_sequence=store.next_batch_sequence(lease, ""))
        if job == "b":
            store.commit_batch(lease, batch_id, {}, {"push": ("dest", [{"n": 1}, {"n": 2}])})
            store.mark_events_in_flight(lease, batch_id, "push", [0, 1])
        else:
            store.record_batch(lease, batch_id, "failed", {"pinned": {}}, error="boom")
        store.release_lease(lease)
    return path


def _state(path, *args):
    return main(["state", args[0], "--url", "sqlite:///%s" % path, *args[1:]])


def test_retry_and_abandon_change_one_failed_batch(state, capsys):
    assert _state(state, "retry", "a-00000002") == 0
    assert "a-00000002 resumes from processing at the job's next run" in capsys.readouterr().out
    assert _state(state, "abandon", "a-00000001", "--job", "a") == 0
    assert "a-00000001 abandoned" in capsys.readouterr().out
    store = open_sqlite(state)
    assert [store.get_batch("a", batch_id)["status"] for batch_id in ("a-00000001", "a-00000002")] == [
        "abandoned", "processing"]


def test_a_job_id_in_two_jobs_needs_the_job(state, capsys):
    assert _state(state, "abandon", "a-00000001") == 2
    assert "job id a-00000001 is in several jobs (a, b): give --job" in capsys.readouterr().err
    assert open_sqlite(state).get_batch("a", "a-00000001")["status"] == "failed"


@pytest.mark.parametrize(("action", "status", "said"), [
    ("resend", "pending", "2 held row(s) will be sent again at the job's next run"),
    ("skip", "failed", "2 held row(s) marked failed (UNKNOWN_OUTCOME)")])
def test_resend_and_skip_settle_an_output_s_held_rows(state, capsys, action, status, said):
    assert _state(state, action, "a-00000001", "--job", "b", "--output", "push") == 0
    assert said in capsys.readouterr().out
    assert [row["status"] for row in open_sqlite(state).list_events("b", "a-00000001")] == [status, status]


@pytest.mark.parametrize("scheme", ["sqlite", "duckdb"])
@pytest.mark.parametrize("action", [["list"], ["show", "a-1"], ["check"], ["migrations"], ["migrate", "--dry-run"]])
def test_only_migrate_creates_a_missing_database_file(tmp_path, capsys, scheme, action):
    path = tmp_path / "typo.db"
    assert main(["state", action[0], "--url", "%s:///%s" % (scheme, path), *action[1:]]) == 2
    assert "no state database at %s (`streamwright state migrate` creates it)" % path in capsys.readouterr().err
    assert not path.exists()
    assert main(["state", "migrate", "--url", "%s:///%s" % (scheme, path)]) == 0
    assert path.exists()


def test_runs_lists_the_run_history_and_purge_drops_old_runs(state, capsys):
    store, now = open_sqlite(state), datetime.datetime.now(datetime.UTC)
    store.record_run("feeds", "sw_old", {"started_at": now - datetime.timedelta(days=40, seconds=3),
                                         "finished_at": now - datetime.timedelta(days=40), "status": "succeeded",
                                         "batches": 2, "passes": 2, "failed_passes": 0})
    store.record_run("feeds", "sw_new", {"started_at": now - datetime.timedelta(seconds=76),
                                         "finished_at": now, "status": "failed", "unbatched_failures": 1,
                                         "error": "lookup 'accounts': cannot connect to postgres\nTraceback"})
    assert _state(state, "runs", "--job", "feeds") == 0
    header, newest, oldest = capsys.readouterr().out.splitlines()
    assert header.split() == ["JOB", "RUN_ID", "STATUS", "STARTED", "DURATION", "BATCHES", "PASSES", "UNBATCHED",
                              "ERROR"]
    assert newest.startswith("feeds  sw_new  failed") and "76.0s" in newest and newest.endswith(
        "lookup 'accounts': cannot connect to postgres") and "sw_old" in oldest
    assert _state(state, "runs", "--status", "failed", "--since", "1d", "--json") == 0
    assert [json.loads(line)["run_id"] for line in capsys.readouterr().out.splitlines()] == ["sw_new"]
    assert _state(state, "runs", "--run-id", "sw_new") == 0
    shown = json.loads(capsys.readouterr().out)
    assert shown["job_name"] == "feeds" and shown["failures"] == [] and shown["unbatched_failures"] == 1
    store.record_run("other", "sw_new", {"started_at": now, "finished_at": now, "status": "succeeded"})
    assert _state(state, "runs", "--run-id", "sw_new") == 2
    assert "run id sw_new is in several jobs (feeds, other): give the job" in capsys.readouterr().err
    assert _state(state, "runs", "--run-id", "sw_none") == 1 and "no run sw_none" in capsys.readouterr().err
    assert _state(state, "purge", "--job", "feeds") == 0
    assert capsys.readouterr().out == "purged 0 batch(es) and 1 run(s) of feeds\n"
    assert [(run["job_name"], run["run_id"]) for run in store.list_runs()] == [("other", "sw_new"), ("feeds", "sw_new")]


def test_a_url_password_is_never_written(capsys):
    url = "postgresql://user:hunter2-SECRET@127.0.0.1:1/db?connect_timeout=1"
    assert main(["state", "list", "--url", url]) != 0
    captured = capsys.readouterr()
    assert "hunter2-SECRET" not in captured.out + captured.err


def test_state_changes_say_missing_tables_and_database_errors_in_one_line(state, capsys, monkeypatch):
    connection = sqlite3.connect(state)
    connection.executescript("DROP TABLE sw_cache_parts; DROP TABLE sw_cache;")   # a store of an earlier release
    connection.close()
    assert _state(state, "purge", "--job", "a", "--older-than", "0s") == 1
    out, err = capsys.readouterr()
    assert out == "" and "need migrations: 0001_initial_schema (sw_cache, sw_cache_parts)" in err
    assert _state(state, "migrate") == 0
    assert capsys.readouterr().out.startswith("Created sw_cache, sw_cache_parts of migration 0001_initial_schema in ")
    def broken(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error\nmore detail")

    monkeypatch.setattr(SqlStateStore, "purge_batches", broken)
    assert _state(state, "purge", "--job", "a", "--older-than", "0s") == 1
    err = capsys.readouterr().err
    assert err.startswith("streamwright state purge: cannot change the state tables in sqlite file ")
    assert "disk I/O error (run `streamwright state check`" in err and "more detail" not in err
    assert "Traceback" not in err
    connection = sqlite3.connect(state)
    connection.execute("DROP TABLE sw_job_keys")
    connection.close()
    assert _state(state, "forget-key", "k", "--job", "a") == 1
    err = capsys.readouterr().err
    assert "cannot read the state tables" in err and "no batch of job" not in err


def test_ack_moves_a_problem_out_of_needs_attention_and_unack_undoes_it(state, capsys):
    assert _state(state, "ack", "a-00000002", "--note", "vendor outage") == 0
    assert capsys.readouterr().out == ("batch a-00000002 acknowledged (failed): the console lists it under "
                                       "Acknowledged\n")
    assert _state(state, "ack", "a-00000002", "--note", "still out") == 0
    assert "acknowledged again (failed)" in capsys.readouterr().out
    assert _state(state, "ack", "a-00000001") == 2
    assert "job id a-00000001 is in several jobs (a, b): give --job" in capsys.readouterr().err
    assert _state(state, "ack", "a-00000001", "--job", "b") == 0 and "(held)" in capsys.readouterr().out
    assert _state(state, "acks", "--json") == 0
    acks = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert {(ack["job_name"], ack["target"], ack["kind"], ack["note"]) for ack in acks} == {
        ("a", "a-00000002", "failed", "still out"), ("b", "a-00000001", "held", None)}
    assert all(ack["acked_by"].count("@") == 1 for ack in acks)
    assert open_sqlite(state).get_batch("a", "a-00000002")["status"] == "failed"     # nothing else changes
    assert _state(state, "unack", "a-00000002") == 0 and "acknowledgement removed" in capsys.readouterr().out
    assert _state(state, "unack", "a-00000002") == 1 and "is not acknowledged" in capsys.readouterr().err
    assert _state(state, "resend", "a-00000001", "--job", "b") == 0          # settling it drops its acknowledgement
    capsys.readouterr()
    assert open_sqlite(state).list_acks() == []
    for args, code, said in ((["ack"], 2, "give a JOB_ID or RUN_ID, or --job NAME"), (["ack", "nope"], 1,
                             "no batch or run nope in "), (["ack", "x", "--note", "n" * 501], 2, "at most 500")):
        assert _state(state, *args) == code and said in capsys.readouterr().err


def test_ack_job_takes_what_needs_attention_but_held_rows(state, capsys):
    store, now = open_sqlite(state), datetime.datetime.now(datetime.UTC)
    store.record_run("a", "sw_1", {"started_at": now, "finished_at": now, "status": "failed",
                                   "unbatched_failures": 1, "error": "lookup failed"})
    store.record_run("b", "sw_2", {"started_at": now, "finished_at": now, "status": "succeeded"})
    assert _state(state, "ack", "--job", "a", "--note", "old formats") == 0     # its scope's newest batch, its run
    assert capsys.readouterr().out == ("acknowledged 2 item(s) of a (1 failed, 1 run): the console lists them under "
                                       "Acknowledged\n")
    assert _state(state, "ack", "--job", "a") == 0 and "nothing of a needs acknowledging" in capsys.readouterr().out
    assert _state(state, "ack", "--job", "b") == 0
    assert capsys.readouterr().out == ("nothing of b needs acknowledging; left: 1 held (resend or skip each, or ack "
                                       "it by its job id)\n")
    assert _state(state, "ack", "sw_2") == 1
    assert "run sw_2 is succeeded: nothing needs a person" in capsys.readouterr().err
    assert _state(state, "acks", "--job", "a") == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].split() == ["JOB", "TARGET", "KIND", "SCOPE", "BY", "AT", "NOTE"] and len(lines) == 3
    assert lines[1].endswith("old formats")
    assert _state(state, "unack", "--job", "a") == 0
    assert capsys.readouterr().out == "removed 2 acknowledgement(s) of a\n"
    assert _state(state, "acks") == 0 and capsys.readouterr().out.startswith("no acknowledgement in ")


def test_ack_names_who_ran_it_under_sudo(state, capsys, monkeypatch, tmp_path):
    monkeypatch.setattr(getpass, "getuser", lambda: "streamwright")
    monkeypatch.setattr(whoami, "PROC", tmp_path)                   # no login uid, no parents: SUDO_USER alone
    monkeypatch.setenv("SUDO_USER", "alice")
    assert _state(state, "ack", "a-00000002") == 0
    assert open_sqlite(state).list_acks()[0]["acked_by"].startswith("alice (as streamwright)@")
    monkeypatch.delenv("SUDO_USER")
    assert _state(state, "ack", "a-00000002") == 0                    # again: who and when are replaced
    capsys.readouterr()
    assert open_sqlite(state).list_acks()[0]["acked_by"].startswith("streamwright@")

