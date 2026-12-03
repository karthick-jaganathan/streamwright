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

"""spec.lookups and runtime.fan_out: formats, the lookup kinds, exec opt-in, and DuckDB runs per account."""

import collections
import json
import logging
import pathlib
import re
import sqlite3
import sys
import threading
import time
from types import SimpleNamespace

import duckdb
import pytest
import yaml

from streamwright.core.cli import main as cli_main
from streamwright.core.config.inputs import InputError
from streamwright.core.jobs.duckdb.cli import main
from streamwright.core.jobs.duckdb.engine import run_job, validate_job
from streamwright.core.jobs.lookups import (
    LookupExecNotAllowedError,
    LookupFailedError,
    Lookups,
    LookupValueError,
    extract,
    parse_output,
    translate_work,
    work_problems,
)
from streamwright.core.jobs.lookups.passes import run_passes
from streamwright.core.jobs.state import open_sqlite
from streamwright.core.runtime.logs import bind, current_context, log_context
from streamwright.core.runtime.logs.context import context_tag

_SECRET_SCRIPT = """import json, sys
name = sys.argv[sys.argv.index("-s") + 1]
if name == "fail":
    sys.stderr.write("vault says no\\n"); sys.exit(3)
print(json.dumps(json.dumps({"credentials": {"clientId": "cid-" + name, "clientSecret": "s3cr3t"}})))
"""


def test_outputs_parse_as_text_json_or_json_in_a_string_and_fields_pick_their_part():
    assert parse_output("  tok123\n") == "tok123"
    assert parse_output('{"a": 1}') == {"a": 1}
    assert parse_output('"{\\"a\\": {\\"b\\": [\\"x\\"]}}"') == {"a": {"b": ["x"]}}
    assert parse_output('"plain"') == "plain" and parse_output("123", "text") == "123"
    with pytest.raises(LookupValueError, match="not JSON"):
        parse_output("nope", "json")
    holder = {"status": "ok", "auth": '{"client_id": "c1", "items": [{"id": 7}]}'}
    assert extract(holder, "auth.client_id") == "c1" and extract(holder, "auth.items[0].id") == 7
    with pytest.raises(LookupValueError, match="auth has no 'missing'"):
        extract(holder, "auth.missing")


def _accounts_db(path):
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE accounts (account_id TEXT, client_id TEXT, login TEXT, token_b64 TEXT)")
        conn.executemany("INSERT INTO accounts VALUES (?, ?, ?, ?)", [
            ("a1", "c1", "one@x", "dG9rLWEx"), ("a2", "c1", "two@x", "dG9rLWEy"), ("a3", "c2", "three@x", "dG9rLWEz"),
            ("a0", "c9", "bad@x", "***not base64***"), ("a4", "c9", "four@x", "dG9rLWE0")])
    return str(path)


def _lookups(tmp_path, **overrides):
    lookups = {
        "accounts": {"type": "database", "connection": "creds", "rows": "many", "secret_fields": ["token_b64"],
                     "query": "SELECT account_id, login, token_b64 FROM accounts WHERE (:client_id IS NULL OR "
                              "client_id = :client_id) AND (:account_ids IS NULL OR account_id IN :account_ids) "
                              "ORDER BY account_id",
                     "params": {"client_id": "{{ config.client_id }}", "account_ids": "{{ config.account_ids }}"},
                     "transforms": {"token": {"type": "builtin", "apply": "base64", "value": "{{ row.token_b64 }}"}}},
        "app": {"type": "command", "command": [sys.executable, str(tmp_path / "secrets_cli.py"), "-s",
                                               "{{ config.client_id }}"]},
    }
    lookups.update(overrides)
    return lookups


def _job(tmp_path, **extra):
    (tmp_path / "secrets_cli.py").write_text(_SECRET_SCRIPT)
    job = {"kind": "DuckDBJob", "name": "per_account",
           "spec": {"config": {"client_id": {"type": "string", "required": False},
                               "account_ids": {"type": "list", "items": "string", "required": False},
                               "account_id": {"type": "string", "lookup": {"from": "account", "field": "account_id"}},
                               "login": {"type": "string", "lookup": {"from": "account", "field": "login"}}},
                    "secrets": {"refresh_token": {"type": "string", "lookup": {"from": "account", "field": "token"}},
                                "client_secret": {"type": "string",
                                                  "lookup": {"from": "app", "field": "credentials.clientSecret"}}},
                    "lookups": _lookups(tmp_path)},
           "connections": {"creds": {"provider": "sqlite", "path": _accounts_db(tmp_path / "creds.db")},
                           "wh": {"provider": "duckdb", "path": str(tmp_path / "wh.duckdb")}},
           "steps": [{"name": "s",
                      "sql": "SELECT '{{ config.account_id }}' AS account, '{{ config.login }}' AS login"}],
           "outputs": [{"name": "o", "connection": "wh", "step": "s", "table": "t", "mode": "append"}],
           "runtime": {"fan_out": {"over": "accounts", "as": "account"},
                       "state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True,
                                 "scope": "account:{{ config.account_id }}"}}}
    job.update(extra)
    path = tmp_path / "job.yaml"
    path.write_text(yaml.safe_dump(job))
    return str(path), job


def _rows(tmp_path):
    with duckdb.connect(str(tmp_path / "wh.duckdb")) as conn:
        return conn.execute("SELECT account, login FROM t ORDER BY account").fetchall()


def test_a_database_lookup_that_cannot_connect_names_its_connection_logs_once_and_the_summary_names_the_job(
        tmp_path, caplog, monkeypatch):
    pytest.importorskip("psycopg")
    monkeypatch.setenv("STREAMWRIGHT_SECRET_DB_PASSWORD", "pw-secret")
    path, job = _job(tmp_path)
    job["spec"]["secrets"]["db_password"] = {"type": "string"}
    job["connections"]["creds"] = {"provider": "postgres", "host": "127.0.0.1", "port": 1, "database": "users",
                                   "user": "reader", "password": "{{ secrets.db_password }}"}
    pathlib.Path(path).write_text(yaml.safe_dump(job))
    state = open_sqlite(str(tmp_path / "state.db"))
    state.initialize()
    summary = tmp_path / "summary.json"
    assert main(["run", path, "--allow-lookup-exec", "--summary", str(summary)]) == 1
    found = json.loads(summary.read_text())
    assert found["job"] == "per_account" and found["error"].startswith(
        "LookupFailedError: lookup 'accounts': cannot connect to postgres connection 'creds' "
        "(reader@127.0.0.1:1/users): ")
    failures = [record for record in caplog.records if getattr(record, "event", "") == "lookup_failed"]
    assert len(failures) == 1 and failures[0].levelname == "ERROR" and failures[0].lookup == "accounts"
    assert "pw-secret" not in caplog.text and "pw-secret" not in summary.read_text()
    run = state.list_runs("per_account")[0]                    # no batch holds it: the run history does
    assert (run["status"], run["batches"], run["unbatched_failures"]) == ("failed", 0, 1)
    assert "cannot connect to postgres connection 'creds'" in run["error_message"]
    assert "pw-secret" not in run["error_message"] and run["run_id"].startswith("sw_")


def test_a_database_lookup_binds_lists_and_nulls_and_masks_its_secret_columns_and_transforms(tmp_path):
    _, job = _job(tmp_path)
    masked = []
    lookups = Lookups(job, {"account_ids": "a2,a3"}, {"client_secret": "given"}, enrol=masked.append)
    items = lookups.items()
    assert [label for label, _ in items] == ["a2", "a3"]
    config, secrets = lookups.inputs(items[1][1])
    assert (config["account_id"], config["login"], secrets["refresh_token"]) == ("a3", "three@x", "tok-a3")
    assert secrets["client_secret"] == "given" and {"dG9rLWEz", "tok-a3"} <= set(masked)  # explicit wins
    assert [label for label, _ in Lookups(job, {"client_id": "c1", "account_ids": "a2,a3"}, {}).items()] == ["a2"]
    unopted = Lookups(job, {"account_ids": "a1"}, {})
    with pytest.raises(LookupExecNotAllowedError, match="runs a command: allow it with --allow-lookup-exec"):
        unopted.inputs(unopted.items()[0][1])        # client_secret needs the command lookup


def test_a_value_given_for_an_input_bound_to_the_item_picks_items_and_each_pass_keeps_its_own(tmp_path, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.lookups")
    path, job = _job(tmp_path)
    lookups = Lookups(job, {"account_id": "a2, a3"}, {"client_secret": "given"})    # a run-wide value still wins
    items = lookups.items()
    assert [label for label, _ in items] == ["a2", "a3"]
    config, secrets = lookups.inputs(items[1][1])
    assert (config["account_id"], config["login"], secrets["refresh_token"]) == ("a3", "three@x", "tok-a3")
    assert secrets["client_secret"] == "given"
    assert "fan_out: accounts: 2 of 5 item(s) picked by account_id=a2,a3" in caplog.text
    assert [label for label, _ in Lookups(job, {"login": ["one@x", "four@x"]}, {}).items()] == ["a1", "a4"]
    with pytest.raises(LookupFailedError, match="accounts gave no item picked by account_id=zz"):
        Lookups(job, {"account_id": "zz"}, {}).items()
    assert main(["validate", path, "--set", "account_id=a1,a3"]) == 0
    assert main(["run", path, "--set", "account_id=a3", "--allow-lookup-exec"]) == 0     # a0's bad token: not run
    assert _rows(tmp_path) == [("a3", "three@x")]
    nested = _nested(tmp_path, [("a", 3), ("b", 2)], on_empty="skip")
    outcomes = run_passes(Lookups(nested, {"feed": "a-1,b-0"}, {}, allow_exec=True), lambda *_: (0, None))
    assert [(found.label, [feed.label for feed in found.passes]) for found in outcomes] == [
        ("a", ["a-1"]), ("b", ["b-0"])]


def test_one_value_for_an_input_that_differs_per_item_is_refused_and_a_pick_must_fit_the_input(tmp_path, capsys):
    _, job = _job(tmp_path)
    with pytest.raises(InputError, match=r"secret 'refresh_token' comes from each account .* STREAMWRIGHT_SECRET_"):
        Lookups(job, {}, {"refresh_token": "tok"})
    nested = _nested(tmp_path, [("a", 1)])
    nested["spec"]["config"].update(
        who={"type": "string", "lookup": {"from": "auth", "field": "token"}},
        size={"type": "integer", "lookup": {"from": "account", "field": "feeds"}},
        code={"type": "string", "pattern": "^[0-9]{3}$", "lookup": {"from": "account", "field": "account"}})
    with pytest.raises(InputError, match="config 'who' comes from lookup auth, once per account"):
        Lookups(nested, {"who": "x"}, {})
    with pytest.raises(InputError, match="config 'size': expected a whole number"):
        Lookups(nested, {"size": "1,x"}, {})
    path = tmp_path / "nested.yaml"
    path.write_text(yaml.safe_dump(nested))
    assert main(["validate", str(path), "--set", "who=x"]) == 1
    assert "config 'who' comes from lookup auth" in capsys.readouterr().err
    assert main(["run", str(path), "--dry-run", "--set", "size=1,2"]) == 0     # stand-ins of their type, no pattern
    assert "o " in capsys.readouterr().out


def test_a_postgres_lookup_gives_the_driver_the_connection_s_options(tmp_path, monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    urls = []

    def connect(url, **kwargs):
        urls.append(url)
        raise psycopg.OperationalError("timeout expired")

    monkeypatch.setattr(psycopg, "connect", connect)
    _, job = _job(tmp_path)
    job["connections"]["creds"] = {"provider": "postgres", "host": "db.example.internal", "database": "users",
                                   "user": "reader", "sslmode": "require",
                                   "options": {"connect_timeout": "10", "application_name": "sw lookups"}}
    lookups = Lookups(job, {"client_id": "c1"}, {}, allow_exec=True)
    with pytest.raises(LookupFailedError, match="cannot connect to postgres connection 'creds'"):
        lookups.items()
    assert urls[0].endswith("/users?sslmode=require&connect_timeout=10&application_name=sw%20lookups")


def test_a_command_lookup_gets_no_shell_and_fails_by_name_without_its_stderr(tmp_path):
    _, job = _job(tmp_path)
    job["spec"]["lookups"]["app"]["command"][-1] = "{{ config.vault }}"
    job["spec"]["config"]["vault"] = {"type": "string", "required": False}
    job["spec"]["config"]["oauth_id"] = {"type": "string", "lookup": {"from": "app", "field": "credentials.clientId"}}
    allowed = Lookups(job, {"account_ids": "a1", "vault": "x; echo pwned"}, {}, allow_exec=True)
    config, _ = allowed.inputs(allowed.items()[0][1])
    assert config["oauth_id"] == "cid-x; echo pwned"        # one argument, never a shell
    failing = Lookups(job, {"vault": "fail", "account_ids": "a1"}, {}, allow_exec=True)
    with pytest.raises(LookupFailedError) as raised:
        failing.inputs(failing.items()[0][1])
    assert "failed with exit code 3" in str(raised.value) and "vault says no" not in str(raised.value)


def test_fan_out_runs_each_account_in_its_own_scope_by_client_or_by_id(tmp_path, capsys):
    path, _ = _job(tmp_path)
    summary = tmp_path / "summary.json"
    assert main(["run", path, "--set", "client_id=c1", "--allow-lookup-exec", "--summary", str(summary)]) == 0
    written = json.loads(summary.read_text())
    assert written["fan_out"] == {"over": "accounts", "as": "account"}
    assert [(p["item"], p["status"]) for p in written["passes"]] == [("a1", "ok"), ("a2", "ok")]
    assert "s3cr3t" not in summary.read_text() and "tok-a1" not in capsys.readouterr().err
    assert main(["run", path, "--set", "account_ids=a3", "--allow-lookup-exec"]) == 0       # one account
    assert _rows(tmp_path) == [("a1", "one@x"), ("a2", "two@x"), ("a3", "three@x")]
    assert cli_main(["state", "list", "--url", "sqlite:///%s" % (tmp_path / "state.db"), "--json"]) == 0
    assert {json.loads(line)["scope"] for line in capsys.readouterr().out.splitlines()} == {
        "account:a1", "account:a2", "account:a3"}
    runs = open_sqlite(str(tmp_path / "state.db")).list_runs("per_account")
    assert [(run["status"], run["passes"], run["failed_passes"], run["batches"]) for run in runs] == [
        ("succeeded", 1, 0, 1), ("succeeded", 2, 0, 2)]                               # newest first
    assert main(["run", path, "--set", "client_id=c1"]) == 2                               # no opt-in
    assert "--allow-lookup-exec" in capsys.readouterr().err


def test_fan_out_returns_the_rows_of_every_pass_in_one_response(tmp_path):
    _, job = _job(tmp_path)
    job["connections"]["caller"] = {"provider": "response"}
    job["outputs"].append({"name": "seen", "connection": "caller", "step": "s"})
    result = run_job(job, config={"client_id": "c1"}, allow_lookup_exec=True)
    assert result.responses == {"seen": {"rows": [{"account": "a1", "login": "one@x"},
                                                  {"account": "a2", "login": "two@x"}],
                                         "total": 2, "complete": True, "truncated": False}}


def test_one_failing_account_does_not_stop_the_others_unless_on_failure_stop(tmp_path, capsys):
    path, _ = _job(tmp_path)
    assert main(["run", path, "--set", "client_id=c9", "--allow-lookup-exec"]) == 1
    err = capsys.readouterr().err
    # the command's recap of the run is the run's: its job and request id
    assert re.search(r" ERROR streamwright\.duckdb \[per_account req=sw_\S+\]: account a0 failed: "
                     r"LookupFailedError", err)
    assert "account a4 ok" in err
    assert "1 of 2 account(s) failed or did not run: a0" in err
    assert main(["run", path, "--set", "client_id=c9", "--allow-lookup-exec", "--fan-out-on-failure", "stop"]) == 1
    assert re.search(r" WARNING streamwright\.duckdb \[per_account req=sw_\S+\]: account a4 not run",
                     capsys.readouterr().err)
    assert main(["run", path, "--set", "client_id=none", "--allow-lookup-exec"]) == 1     # on_empty: fail
    assert "gave no item" in capsys.readouterr().err


class _Items:
    """Lookups with fixed fan-out items: rows of an account and a manager."""

    def __init__(self, rows, **fan_out):
        self.rows, self.job = rows, {"name": "j"}
        self.levels = [dict(over="feeds", concurrency=3, on_failure="continue", **fan_out, **{"as": "feed"})]

    def items(self, chain=()):
        return [(row["id"], SimpleNamespace(value=row, label=row["id"], name="feed")) for row in self.rows]

    def inputs(self, path=()):
        return {"row": path[-1].value}, {}

    def release(self, chain):
        pass


def test_concurrency_per_caps_the_passes_of_one_value_and_passes_over_a_full_one(caplog):
    caplog.set_level(logging.INFO, logger="streamwright.lookups")
    rows = [{"id": "a%d" % n, "account": "a"} for n in range(4)] + [{"id": "b1", "account": "b"},
                                                                     {"id": "n1", "account": None}]
    lock, running, peak, order = threading.Lock(), collections.Counter(), collections.Counter(), []

    def run_one(label, config, secrets):
        key = config["row"]["account"]
        with lock:
            running[key] += 1
            running["all"] += 1
            for name in running:
                peak[name] = max(peak[name], running[name])
            order.append(label)
        time.sleep(0.05)
        with lock:
            running[key] -= 1
            running["all"] -= 1
        return 0, None

    outcomes = run_passes(_Items(rows, concurrency_per={"account": 2}), run_one)
    assert [outcome.status for outcome in outcomes] == ["ok"] * 6
    assert peak["a"] == 2 and peak["all"] == 3
    assert order.index("b1") < order.index("a2")             # b1 starts while account a is full
    assert "1 item(s) have no account: not limited by it" in caplog.text
    with pytest.raises(LookupFailedError, match="no item has a column 'acount'"):
        run_passes(_Items(rows, concurrency_per={"acount": 2}), run_one)


_COUNTED = """import json, sys
with open(sys.argv[1], "a") as calls:
    calls.write(sys.argv[2] + "\\n")
print(json.dumps({"token": "tok-" + sys.argv[2]}))
"""


def _nested(tmp_path, accounts, **inner):
    """A job over accounts, then each account's feeds (a sql lookup reading the account): `accounts` (name, feeds);
    an account named x cannot list its feeds. Its `auth` lookup (a command) reads the account."""
    (tmp_path / "auth.py").write_text(_COUNTED)
    with sqlite3.connect(tmp_path / "accounts.db") as conn:
        conn.execute("DROP TABLE IF EXISTS accounts")
        conn.execute("CREATE TABLE accounts (account TEXT, feeds INTEGER)")
        conn.executemany("INSERT INTO accounts VALUES (?, ?)", accounts)
    return {"kind": "DuckDBJob", "name": "feeds",
            "spec": {"config": {"account": {"type": "string", "lookup": {"from": "account", "field": "account"}},
                                "feed": {"type": "string", "lookup": {"from": "feed", "field": "id"}}},
                     "secrets": {"token": {"type": "string", "lookup": {"from": "auth", "field": "token"}}},
                     "lookups": {
                         "accounts": {"type": "database", "connection": "db", "rows": "many",
                                      "query": "SELECT account, feeds FROM accounts ORDER BY rowid"},
                         "feeds": {"type": "sql", "rows": "many", "tables": ["account"],
                                   "query": "SELECT CASE WHEN a.account = 'x' THEN error('cannot list the feeds of x') "
                                            "ELSE a.account || '-' || r.i END AS id, a.account FROM account a, "
                                            "(SELECT unnest(range(feeds)) AS i FROM account) r ORDER BY r.i"},
                         "auth": {"type": "command", "command": [
                             sys.executable, str(tmp_path / "auth.py"), str(tmp_path / "calls.txt"),
                             "{{ account.account }}"]}}},
            "connections": {"lake": {"provider": "files", "roots": [str(tmp_path / "lake")]},
                            "db": {"provider": "sqlite", "path": str(tmp_path / "accounts.db")}},
            "steps": [{"name": "s", "sql": "SELECT '{{ config.feed }}' AS feed"}],
            "outputs": [{"name": "o", "connection": "lake", "step": "s", "path": "{{ config.feed }}.csv",
                         "format": "csv", "mode": "overwrite"}],
            "runtime": {"fan_out": {"over": "accounts", "as": "account", "key": "account", "concurrency": 2,
                                    "fan_out": dict({"over": "feeds", "as": "feed", "key": "id", "concurrency": 2},
                                                    **inner)},
                        "state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True,
                                  "scope": "account:{{ config.account }}:feed:{{ config.feed }}"}}}


def _work(tmp_path, accounts):
    """_nested's job in the work's own shape: top-level fan_out, the steps and the state read the items."""
    job = _nested(tmp_path, accounts)
    lookups = job["spec"]["lookups"]
    feeds = dict(lookups["feeds"], query=lookups["feeds"]["query"])
    job["spec"] = {"secrets": job["spec"]["secrets"]}
    job["fan_out"] = {"each": {"as": "account", "key": "account", "concurrency": 2, "over": lookups["accounts"],
                               "lookups": {"auth": lookups["auth"]},
                               "each": {"as": "feed", "key": "id", "concurrency": 2, "over": feeds}}}
    job["steps"] = [{"name": "s", "sql": "SELECT '{{ feed.id }}' AS feed"}]
    job["outputs"][0]["path"] = "{{ feed.id }}.csv"
    job["runtime"] = {"state": dict(job["runtime"]["state"], scope="account:{{ account.account }}:feed:{{ feed.id }}")}
    return job


def test_the_work_s_own_shape_becomes_runtime_fan_out_lookups_and_inputs_bound_to_the_items():
    job = {"kind": "DuckDBJob", "name": "j", "spec": {"config": {"day": {"type": "string"}}},
           "fan_out": {"lookups": {"pending": {"type": "sql", "tables": ["x"], "query": "SELECT 1", "rows": "many"}},
                       "each": {"as": "account", "key": "id", "concurrency": 2,
                                "over": {"type": "database", "connection": "db", "rows": "many", "query": "SELECT *",
                                         "secret_fields": ["key"], "transforms": {"token": {"type": "builtin",
                                                                                           "apply": "base64",
                                                                                           "value": "{{ row.t }}"}}},
                                "lookups": {"customer": {"type": "command", "command": ["c", "{{ account.id }}"]}},
                                "each": {"as": "feed", "over": "pending"}}},
           "connections": {"api": {"provider": "rest", "token": "{{ account.token }}", "key": "{{ account.key }}"}},
           "steps": [{"name": "s", "sql": "SELECT '{{ feed.path }}', {{ account.id }}, '{{ config.day }}'"}],
           "outputs": [{"name": "o", "connection": "api", "arguments": {"customer": "{{ account.meta.cid }}"}}],
           "runtime": {"state": {"scope": "a:{{ account.id }}:f:{{ feed.name }}"}}}
    done = translate_work(job)
    assert "fan_out" not in done and "fan_out" in job and translate_work(done) is done          # a copy, once
    assert done["runtime"]["fan_out"] == {"as": "account", "key": "id", "concurrency": 2, "over": "account_items",
                                          "fan_out": {"as": "feed", "over": "pending"}}
    assert sorted(done["spec"]["lookups"]) == ["account_items", "customer", "pending"]
    assert done["spec"]["lookups"]["customer"]["command"] == ["c", "{{ account.id }}"]       # a lookup reads items
    assert done["connections"]["api"] == {"provider": "rest", "token": "{{ secrets.account__token }}",
                                          "key": "{{ secrets.account__key }}"}              # masked, never pinned
    assert done["steps"][0]["sql"] == "SELECT '{{ config.feed__path }}', {{ config.account__id }}, '{{ config.day }}'"
    assert done["outputs"][0]["arguments"] == {"customer": "{{ config.account__meta_cid }}"}
    assert done["runtime"]["state"]["scope"] == "a:{{ config.account__id }}:f:{{ config.feed__name }}"
    assert done["spec"]["config"]["account__meta_cid"] == {"type": "string",
                                                          "lookup": {"from": "account", "field": "meta.cid"}}
    assert sorted(done["spec"]["secrets"]) == ["account__key", "account__token"]


def test_an_inner_items_secret_columns_count_when_its_lookup_is_an_outer_levels_and_names_never_collide():
    job = {"spec": {"config": {"account__meta_id_2": {"type": "integer"}}},
           "fan_out": {"each": {"as": "account", "over": "accounts",
                                "lookups": {"feeds": {"type": "sql", "rows": "many", "tables": ["account"],
                                                      "query": "SELECT 1", "secret_fields": ["token"]}},
                                "each": {"as": "feed", "over": "feeds"}}},
           "steps": [{"name": "s", "sql": "SELECT '{{ feed.token }}', '{{ account.meta.id }}', "
                                          "'{{ account.meta_id }}', '{{ account.meta.id }}'"}]}
    done = translate_work(job)
    assert done["spec"]["secrets"] == {"feed__token": {"type": "string", "lookup": {"from": "feed", "field": "token"}}}
    assert done["steps"][0]["sql"] == ("SELECT '{{ secrets.feed__token }}', '{{ config.account__meta_id }}', "
                                       "'{{ config.account__meta_id_3 }}', '{{ config.account__meta_id }}'")
    assert done["spec"]["config"]["account__meta_id_3"]["lookup"] == {"from": "account", "field": "meta_id"}
    assert done["spec"]["config"]["account__meta_id_2"] == {"type": "integer"}            # the job's own, kept


@pytest.mark.parametrize(("work", "runtime", "path", "message"), [
    ({"each": {"as": "a", "over": "x"}}, {"fan_out": {"over": "x"}}, "fan_out", "do not go together"),
    ({"lookups": {}}, None, "fan_out.each", "fan_out needs each"),
    ({"each": {"as": "1x", "over": "x"}}, None, "fan_out.each.as", "as must name the item"),
    ({"each": {"as": "a", "over": {"type": "sql"}, "lookups": {"a_items": {}}}}, None, "fan_out.each.lookups.a_items",
     "lookup 'a_items' is also at fan_out.each.over"),
    ({"each": {"as": "a", "over": "x", "each": {"as": "b", "over": "y", "fanout": 1}}}, None,
     "fan_out.each.each.fanout", "unknown key 'fanout'"),
])
def test_a_work_the_engines_cannot_take_is_left_as_written_and_named(work, runtime, path, message):
    job = {"fan_out": work, **({"runtime": runtime} if runtime else {})}
    problems = work_problems(job)
    assert translate_work(job) is job and any(".".join(found) == path and message in text
                                              for found, text in problems), problems


def test_a_job_in_the_work_s_own_shape_runs_its_passes_and_picks_by_an_item_column(tmp_path):
    job = _work(tmp_path, [("a", 2), ("b", 1)])
    assert validate_job(job).valid, validate_job(job).issues
    result = run_job(job, allow_lookup_exec=True)
    assert result.exit_code == 0, result.error
    assert sorted(path.name for path in (tmp_path / "lake").iterdir()) == ["a-0.csv", "a-1.csv", "b-0.csv"]
    store = open_sqlite(str(tmp_path / "state.db"))
    assert sorted(batch["scope"] for batch in store.list_batches("feeds", limit=10)) == [
        "account:a:feed:a-0", "account:a:feed:a-1", "account:b:feed:b-0"]
    picked = run_job(job, config={"account.account": "b"}, allow_lookup_exec=True)
    assert picked.exit_code == 0 and [entry["item"] for entry in picked.passes] == ["b"]


def test_a_job_in_the_work_s_own_shape_is_told_its_problems_where_it_has_them(tmp_path):
    job = _work(tmp_path, [("a", 1)])
    job["fan_out"]["lookups"] = {"seed": {"type": "sql", "rows": "many", "tables": [], "query": "SELECT 1"}}
    job["fan_out"]["each"]["over"] = {"type": "command", "command": ["echo", "[]"], "format": "json"}
    del job["fan_out"]["each"]["each"]["over"]["tables"]
    job["runtime"]["state"].update(scope="account:{{ account.account }}", sqlite="{{ account.account }}.db")
    found = {(issue.path, issue.message) for issue in validate_job(job).issues}
    assert {("fan_out.each.over", "account's over needs rows: many"),
            ("fan_out.lookups.seed.tables", "needs at least 1 entry"),
            ("fan_out.each.each.over.tables", "`tables` is required"),
            ("runtime.state", "the state store reads account.account, an input of each fan_out item: one store "
                              "serves the whole run")} <= found, found
    assert any(path == "runtime.state.scope" and "(e.g. feed:{{ feed.ID }})" in text for path, text in found)


def test_a_run_whose_state_store_only_a_lookup_names_is_in_its_run_history(tmp_path):
    state = str(tmp_path / "found.db")
    job = {"kind": "DuckDBJob", "name": "found",
           "spec": {"config": {"state_path": {"type": "string", "lookup": {"from": "paths", "field": "state"}}},
                    "lookups": {"paths": {"type": "command", "format": "json", "command": [
                        sys.executable, "-c", "import json; print(json.dumps({'state': %r}))" % state]}}},
           "connections": {"wh": {"provider": "duckdb", "path": ":memory:"}},
           "steps": [{"name": "s", "sql": "SELECT 1 AS n"}],
           "outputs": [{"name": "o", "connection": "wh", "step": "s", "table": "t", "mode": "overwrite"}],
           "runtime": {"state": {"sqlite": "{{ config.state_path }}", "apply_migrations": True}}}
    assert run_job(job, allow_lookup_exec=True).exit_code == 0
    assert [run["status"] for run in open_sqlite(state).list_runs("found")] == ["succeeded"]


def test_nested_fan_out_runs_two_accounts_at_a_time_each_two_feeds_at_once_and_looks_an_account_up_once(tmp_path):
    job = _nested(tmp_path, [("a", 3), ("b", 2), ("c", 2)])
    lock, running, peak, events = threading.Lock(), collections.Counter(), collections.Counter(), []

    def run_one(label, config, secrets):
        account = config["account"]
        assert secrets["token"] == "tok-" + account and label == config["feed"]
        with lock:
            running[account] += 1
            peak[account] = max(peak[account], running[account])
            peak["accounts"] = max(peak["accounts"], sum(1 for value in running.values() if value))
            events.append(("start", account))
        time.sleep(0.03 if account == "b" else 0.06)
        with lock:
            running[account] -= 1
            events.append(("end", account))
        return 0, None

    outcomes = run_passes(Lookups(job, {}, {}, allow_exec=True), run_one)
    assert [(outcome.label, outcome.status, [found.label for found in outcome.passes]) for outcome in outcomes] == [
        ("a", "ok", ["a-0", "a-1", "a-2"]), ("b", "ok", ["b-0", "b-1"]), ("c", "ok", ["c-0", "c-1"])]
    assert peak["accounts"] == 2 and max(peak[name] for name in "abc") == 2
    last_b = max(index for index, event in enumerate(events) if event == ("end", "b"))
    assert events.index(("start", "c")) > last_b              # c waits for an account (b, the first) to end
    assert sorted((tmp_path / "calls.txt").read_text().split()) == ["a", "b", "c"]   # once per account


def test_an_account_whose_feeds_cannot_be_listed_fails_alone_and_the_summary_nests_its_feeds(tmp_path, capsys):
    job = _nested(tmp_path, [("a", 2), ("x", 1), ("e", 0)], on_empty="skip")
    path = tmp_path / "job.yaml"
    path.write_text(yaml.safe_dump(job))
    summary = tmp_path / "summary.json"
    assert main(["run", str(path), "--allow-lookup-exec", "--summary", str(summary)]) == 1
    found = json.loads(summary.read_text())
    assert found["fan_out"] == {"over": "accounts", "as": "account", "fan_out": {"over": "feeds", "as": "feed"}}
    assert [(entry["item"], entry["status"], [(feed["item"], feed["status"]) for feed in entry["passes"]])
            for entry in found["passes"]] == [("a", "ok", [("a-0", "ok"), ("a-1", "ok")]), ("x", "failed", []),
                                              ("e", "skipped", [])]
    assert "cannot list the feeds of x" in found["passes"][1]["error"]
    assert found["error"] == "1 of 3 account(s) failed or did not run: x" and len(found["job_ids"]) == 2
    err = capsys.readouterr().err
    assert re.search(r"INFO streamwright\.duckdb \[feeds req=sw_\S+\]: account a feed a-1 ok: 1 batch\(es\); "
                     r"o 1 rows", err)
    assert re.search(r"INFO streamwright\.duckdb \[feeds req=sw_\S+\]: account a ok: 2 feed\(s\)", err)
    assert re.search(r"ERROR streamwright\.duckdb \[feeds req=sw_\S+\]: account x failed: LookupFailedError: .*cannot "
                     r"list the feeds of x", err)
    assert "ERROR streamwright.lookups [feeds account=x" in err and "fan_out: feeds gave no item for account e" in err
    store = open_sqlite(str(tmp_path / "state.db"))
    run = store.get_run("feeds", store.list_runs("feeds")[0]["run_id"])
    assert (run["passes"], run["failed_passes"], run["unbatched_failures"], run["batches"]) == (2, 0, 1, 2)
    assert [(failure["item"], failure["job_ids"]) for failure in run["failures"]] == [("account=x", [])]
    assert "cannot list the feeds of x" in run["failures"][0]["error_message"]
    job["runtime"]["fan_out"]["fan_out"]["on_empty"] = "fail"
    path.write_text(yaml.safe_dump(job))
    assert main(["run", str(path), "--allow-lookup-exec", "--summary", str(summary)]) == 1
    assert json.loads(summary.read_text())["error"] == "2 of 3 account(s) failed or did not run: x, e"


def test_an_account_lease_is_taken_once_for_its_feeds_and_holds_back_another_run_of_that_account(tmp_path, capsys):
    job = _nested(tmp_path, [("a", 3), ("b", 2)])
    job["runtime"]["state"]["lease"] = "account:{{ config.account }}"
    job["runtime"]["fan_out"]["concurrency"] = 1                          # a, then b
    path = tmp_path / "job.yaml"
    path.write_text(yaml.safe_dump(job))
    assert main(["run", str(path), "--allow-lookup-exec"]) == 0           # two feeds of an account at once
    store = open_sqlite(str(tmp_path / "state.db"))
    assert store.all_leases() == []                                        # released when its feeds ended
    batches = store.list_batches("feeds", limit=50)
    assert len({batch["scope"] for batch in batches}) == 5 and {batch["lease"] for batch in batches} == {
        "account:a", "account:b"}                                          # a scope per feed, a lease per account
    other = store.acquire_lease("feeds", "another-run", 300, tokens=["scope:account:b"])
    summary = tmp_path / "summary.json"
    assert main(["run", str(path), "--allow-lookup-exec", "--summary", str(summary)]) == 75   # busy: run it later
    found = json.loads(summary.read_text())
    assert found["status"] == "busy" and [(entry["item"], entry["status"]) for entry in found["passes"]] == [
        ("a", "ok"), ("b", "busy")]
    assert "held by another-run" in found["passes"][1]["error"] and "run busy (exit 75)" in capsys.readouterr().err
    run = store.get_run("feeds", store.list_runs("feeds", limit=1)[0]["run_id"])
    assert run["status"] == "busy" and [(f["item"], f["status"]) for f in run["failures"]] == [("account=b", "busy")]
    store.release_lease(other)


def test_a_busy_feed_stops_the_run_and_what_it_did_not_start_is_busy_too(tmp_path):
    job = _nested(tmp_path, [("a", 2), ("b", 1)], concurrency=1)
    job["runtime"]["fan_out"]["concurrency"] = 1
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    other = store.acquire_lease("feeds", "another-run", 300, tokens=["scope:account:a:feed:a-0"])
    result = run_job(job, allow_lookup_exec=True)
    assert (result.exit_code, result.lease_held) == (75, True)
    assert [(entry["item"], entry["status"], [inner["status"] for inner in entry["passes"]])
            for entry in result.passes] == [("a", "busy", ["busy", "busy"]), ("b", "busy", [])]
    store.release_lease(other)


def test_under_prune_a_busy_account_is_skipped_and_the_others_run(tmp_path):
    job = _nested(tmp_path, [("a", 1), ("b", 1), ("c", 1)])
    job["runtime"]["state"].update(lease="account:{{ config.account }}", lock={"policy": "prune"})
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    other = store.acquire_lease("feeds", "another-run", 300, tokens=["scope:account:b"])
    result = run_job(job, allow_lookup_exec=True)
    assert result.exit_code == 0 and [(entry["item"], entry["status"]) for entry in result.passes] == [
        ("a", "ok"), ("b", "busy"), ("c", "ok")]
    store.release_lease(other)


def test_a_run_lease_held_by_another_run_makes_the_run_busy_before_any_item_is_looked_up(tmp_path):
    job = _nested(tmp_path, [("a", 1)])
    job["runtime"]["state"]["lease"] = "all-accounts"                      # reads no item: the run's
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    other = store.acquire_lease("feeds", "another-run", 300, tokens=["scope:all-accounts"])
    result = run_job(job, allow_lookup_exec=True)
    assert (result.exit_code, result.lease_held) == (75, True) and "another-run" in result.error
    assert not (tmp_path / "calls.txt").exists()                           # no account was looked up
    store.release_lease(other)
    assert run_job(job, allow_lookup_exec=True).exit_code == 0 and store.all_leases() == []


def _orphan(tmp_path, config, error=None):
    """_nested's job for account a, with an unfinished batch of a feed it no longer lists (a run that died; with
    `error`, a batch that failed)."""
    job = _nested(tmp_path, [("a", 1)])
    job["runtime"]["state"]["lease"] = "account:{{ config.account }}"
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    died = store.acquire_lease("feeds", "a-run-that-died", 300, tokens=["scope:account:a"])
    scope = "account:a:feed:a-gone"
    manifest = {"batch_ts": "2026-11-30T00:00:00.000000Z", "pinned": {}, "carry": {}, "messages": [],
                "timezone": "UTC", "inputs": {"scope": scope, "config": config, "tokens": []}}
    store.record_batch(died, "orphan", "received", manifest, batch_sequence=store.next_batch_sequence(died, scope),
                       scope=scope, tokens={"accepted": ["scope:account:a"], "skipped": []})
    if error:
        store.record_batch(died, "orphan", "failed", manifest, error=error)
    store.release_lease(died)
    return job, store


def test_an_account_resumes_the_unfinished_job_of_a_feed_that_left_its_listing(tmp_path):
    job, store = _orphan(tmp_path, {"account": "a", "feed": "a-gone"})
    result = run_job(job, allow_lookup_exec=True)
    assert result.exit_code == 0, result.error
    assert store.get_batch("feeds", "orphan")["status"] == "completed" and "orphan" in result.batches
    assert (tmp_path / "lake" / "a-gone.csv").exists() and (tmp_path / "lake" / "a-0.csv").exists()


def test_an_unfinished_job_that_cannot_be_resumed_fails_the_run(tmp_path):
    job, store = _orphan(tmp_path, {"account": "a"})                       # its feed was not pinned
    result = run_job(job, allow_lookup_exec=True)
    assert result.exit_code == 1 and "account:a:feed:a-gone" in result.error and "did not complete" in result.error
    assert (tmp_path / "lake" / "a-0.csv").exists() and store.get_batch("feeds", "orphan")["status"] == "received"


def test_a_failed_job_of_a_scope_no_item_has_is_given_up_under_abandon_without_running_the_job(tmp_path, caplog):
    caplog.set_level(logging.WARNING, logger="streamwright.lookups")
    pinned = {"account": "a", "feed": "a-gone", "feed__ts": "2026-11-26T08:47:00"}    # an input the job dropped since
    job, store = _orphan(tmp_path, pinned, error="4 row(s) were rejected")
    result = run_job(job, allow_lookup_exec=True)
    assert result.exit_code == 0, result.error
    assert store.get_batch("feeds", "orphan")["status"] == "abandoned"
    assert not (tmp_path / "lake" / "a-gone.csv").exists()                 # not run again
    assert "job orphan of scope account:a:feed:a-gone abandoned: it failed" in caplog.text
    (tmp_path / "retry").mkdir()
    job, store = _orphan(tmp_path / "retry", pinned, error="4 row(s) were rejected")
    result = run_job(job, allow_lookup_exec=True, failed_job_policy="retry")        # it would run again, and cannot
    assert result.exit_code == 1 and "unknown config: feed__ts" in result.error and "job(s) orphan" in result.error
    assert "`streamwright state abandon --url URL JOB_ID` gives up" in result.error
    assert store.get_batch("feeds", "orphan")["status"] == "failed"

def test_validate_names_what_a_binding_or_fan_out_gets_wrong(tmp_path, capsys):
    path, job = _job(tmp_path)
    job["runtime"]["state"]["scope"] = "all"
    job["spec"]["secrets"]["client_secret"]["lookup"]["from"] = "vault"
    (tmp_path / "bad.yaml").write_text(yaml.safe_dump(job))
    assert main(["validate", str(tmp_path / "bad.yaml")]) == 1
    err = capsys.readouterr().err
    assert "no lookup 'vault' in spec.lookups" in err and "the scope must name the item" in err
    assert main(["validate", path]) == 0


def test_validate_names_what_a_nested_fan_out_gets_wrong(tmp_path, capsys):
    job = _nested(tmp_path, [("a", 1)])
    path = tmp_path / "nested.yaml"
    path.write_text(yaml.safe_dump(job))
    assert main(["validate", str(path)]) == 0 and "warning" not in capsys.readouterr().err
    job["runtime"]["fan_out"]["fan_out"]["as"] = "account"
    path.write_text(yaml.safe_dump(job))
    assert main(["validate", str(path)]) == 1
    assert "runtime.fan_out.fan_out.as: 'account' names an outer level's item too" in capsys.readouterr().err
    job = _nested(tmp_path, [("a", 1)])
    job["spec"]["lookups"]["accounts"]["params"] = {"feed": "{{ feed.id }}"}
    job["runtime"]["state"]["scope"] = "account:{{ config.account }}"
    path.write_text(yaml.safe_dump(job))
    assert main(["validate", str(path)]) == 1
    err = capsys.readouterr().err
    assert "runtime.fan_out.over: lookup 'accounts' reads the feed item: the items of a level can read only" in err
    assert "the scope must name the innermost item (e.g. feed:{{ config.ID }}" in err
    job = _nested(tmp_path, [("a", 1)])
    job["spec"]["lookups"]["feeds"]["tables"] = ["accounts"]
    job["spec"]["lookups"]["feeds"]["query"] = "SELECT account || '-1' AS id FROM accounts"
    job["spec"]["config"]["account"]["lookup"]["from"] = "feed"
    job["spec"]["config"]["account"]["lookup"]["field"] = "id"
    path.write_text(yaml.safe_dump(job))
    assert main(["validate", str(path)]) == 0
    err = capsys.readouterr().err
    assert "lookup 'feeds' reads no account: every account gets the same feed(s)" in err
    assert "the scope names no input bound to account" in err
    job["runtime"]["fan_out"]["fan_out"]["fan_out"] = {"over": "feeds", "as": "part",
                                                       "fan_out": {"over": "feeds", "as": "piece"}}
    path.write_text(yaml.safe_dump(job))
    assert main(["validate", str(path)]) == 1
    assert "unknown key 'fan_out'" in capsys.readouterr().err          # three levels at most


def test_the_log_context_takes_only_its_keys_cleans_values_nests_and_follows_bound_threads():
    with pytest.raises(ValueError, match="unknown log context key"), log_context(client="x"):
        pass
    with log_context(job="j", labels={"tenant": "t1"}), log_context(item="account=a1", step="line\nbreak"):
        assert dict(current_context()) == {"job": "j", "labels": {"tenant": "t1"}, "item": "account=a1",
                                           "step": "line break"}
        assert context_tag(current_context()) == " [j tenant=t1 account=a1 step=line break]"
        seen = []
        thread = threading.Thread(target=bind(lambda: seen.append(current_context().get("item"))))
        thread.start()
        thread.join()
        assert seen == ["account=a1"]
    assert dict(current_context()) == {}


def test_each_pass_tags_its_own_lines_with_the_job_its_labels_and_its_account(tmp_path, capsys):
    path, job = _job(tmp_path)
    assert main(["run", path, "--set", "client_id=c1", "--allow-lookup-exec", "--fan-out-concurrency", "2"]) == 0
    assert "share the DuckDB database of connection(s) wh: they run one at a time" in capsys.readouterr().err
    job["runtime"]["log"] = {"labels": {"client": "{{ config.client_id }}"}}
    job["connections"]["wh"] = {"provider": "files", "roots": [str(tmp_path / "out")]}
    job["outputs"] = [{"name": "o", "connection": "wh", "step": "s", "mode": "overwrite", "format": "csv",
                       "path": str(tmp_path / "out"), "split_by": ["account"], "file_name": "{account}.csv"}]
    pathlib.Path(path).write_text(yaml.safe_dump(job))
    assert main(["run", path, "--set", "client_id=c1", "--allow-lookup-exec", "--fan-out-concurrency", "2"]) == 0
    tags = {line.split(": ", 1)[0].split("streamwright.duckdb", 1)[1] for line in capsys.readouterr().err.splitlines()
            if "output o: 1 rows" in line}
    assert {re.sub(r" req=sw_[A-Za-z0-9_-]{22}]$", "]", tag) for tag in tags} == {
        " [per_account client=c1 account=a1 output=o]", " [per_account client=c1 account=a2 output=o]"}
    assert len({tag.rsplit(" req=", 1)[1] for tag in tags}) == 1              # one run: one request id
    assert main(["run", path, "--set", "account_ids=a3", "--allow-lookup-exec", "--log-format", "json"]) == 0
    lines = [json.loads(line) for line in capsys.readouterr().err.splitlines() if line.startswith("{")]
    output = next(line for line in lines if line["message"].startswith("output o: 1 rows"))
    assert (output["job"], output["item"], output["output"], output["job_id"].startswith("per_account-")) == (
        "per_account", "account=a3", "o", True)
    assert "labels" not in output                       # client_id not given: the label stays out


def test_labels_use_only_declared_config_inputs(tmp_path, capsys):
    _, job = _job(tmp_path)
    job["runtime"]["log"] = {"labels": {"client": "{{ secrets.client_secret }}", "Bad-Name": "x", "job": "y"}}
    job["runtime"]["fan_out"]["key"] = "token_b64"
    (tmp_path / "labels.yaml").write_text(yaml.safe_dump(job))
    assert main(["validate", str(tmp_path / "labels.yaml")]) == 1
    err = capsys.readouterr().err
    assert "{{ secrets.client_secret }}: a label uses only declared {{ config.* }} inputs" in err
    assert err.count("a label name is lowercase") == 2 and "'token_b64' is a secret field" in err
