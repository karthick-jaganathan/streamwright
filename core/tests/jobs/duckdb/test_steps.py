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

"""Call and source steps: records through the source engine (SourceRunner.collect), loaded into DuckDB."""

import datetime
import os
import re
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import duckdb
import pytest
import yaml

from streamwright.core.cli import main as cli_main
from streamwright.core.jobs import calls
from streamwright.core.jobs.duckdb import steps
from streamwright.core.jobs.duckdb.engine import run_job
from streamwright.core.jobs.duckdb.plugin import JOB_ENGINE
from streamwright.core.jobs.duckdb.steps import _load_records
from streamwright.core.net import policies
from streamwright.core.runtime import components
from streamwright.core.sdk.contract import ConnectorDefinition, Field, Operation


def _job(tmp_path, step, sql):
    return {"kind": "DuckDBJob", "name": "calls",
            "connections": {"wh": {"provider": "duckdb", "path": str(tmp_path / "wh.duckdb")}},
            "steps": [step, {"name": "shaped", "sql": sql}],
            "outputs": [{"name": "out", "connection": "wh", "step": "shaped", "table": "result", "mode": "overwrite"}],
            "runtime": {"state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True}}}


def _rows(tmp_path):
    with duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True) as con:
        return con.execute("SELECT * FROM result ORDER BY ALL").fetchall()


def test_a_call_step_flattens_records_and_partitions_by_an_earlier_step(tmp_path, api):
    def items(request):
        group = request["params"]["group"]
        return 200, {"data": [{"id": (group[0] if isinstance(group, list) else group) + "-1", "n": 1}]}
    api.routes[("GET", "/items")] = items
    job = _job(tmp_path, {"name": "items", "connection": "api", "operation": {
        "path": "/items", "params": {"group": "{{ partition.group }}"}, "records": {"path": "data"}},
        "partitions": [{"from": "groups", "field": "g", "name": "group"}],
        "cache": {"key": "items of {{ partition.group }}"}}, "SELECT id, n FROM items")
    job["connections"]["api"] = {"provider": "restapi", "http": {"base_url": api.url}}
    job["steps"].insert(0, {"name": "groups", "sql": "SELECT unnest(['a', 'b']) AS g"})
    result = run_job(job)
    assert result.exit_code == 0, result.error
    assert _rows(tmp_path) == [("a-1", 1), ("b-1", 1)]          # a cache key of each partition: two answers


def test_call_steps_of_one_connection_share_its_rate_limit_with_shared_by(tmp_path, api, monkeypatch):
    seen = []

    class Limiter(policies.RateLimiter):
        def wait(self):
            seen.append(self)

    monkeypatch.setattr(policies, "RateLimiter", Limiter)
    api.routes[("GET", "/items")] = lambda request: (200, {"data": [{"id": "x"}]})
    step = {"name": "items", "connection": "api", "operation": {"path": "/items", "records": {"path": "data"}}}
    for folder, limit in (("shared", {"shared_by": "acme"}), ("own", {})):
        (tmp_path / folder).mkdir()
        job = _job(tmp_path / folder, step, "SELECT * FROM items UNION ALL SELECT * FROM more")
        job["steps"].insert(1, dict(step, name="more"))
        job["connections"]["api"] = {"provider": "restapi", "http": {"base_url": api.url},
                                     "policy": {"rate_limit": dict({"requests": 100, "per": "1s"}, **limit)}}
        seen.clear()
        assert run_job(job).exit_code == 0
        assert len(seen) == 2 and len({id(limiter) for limiter in seen}) == (1 if limit else 2)


def _counted(api, hits):
    def items(request):
        hits.append(request["path"])
        return 200, {"data": [{"id": "x", "n": 1}, {"id": "y", "n": 2}]}
    api.routes[("GET", "/items")] = items


def test_a_store_cached_call_step_is_answered_from_the_state_store_on_the_next_run(tmp_path, api, capsys):
    hits = []
    _counted(api, hits)
    job = _job(tmp_path, {"name": "items", "connection": "api", "cache": {"scope": "store", "ttl": "1h"},
                          "operation": {"path": "/items", "records": {"path": "data"}},
                          "sql": "SELECT record->>'id' AS id FROM records"}, "SELECT id FROM items")
    job["connections"]["api"] = {"provider": "restapi", "http": {"base_url": api.url}}
    for _ in range(2):
        result = run_job(job)
        assert result.exit_code == 0, result.error
        assert _rows(tmp_path) == [("x",), ("y",)]
    assert hits == ["/items"]
    url = "sqlite:///%s" % (tmp_path / "state.db")
    assert cli_main(["state", "cache", "list", "--url", url]) == 0
    listed = capsys.readouterr().out
    assert re.search(r"calls +items +[0-9a-f]{12} +fresh +2 record\(s\)", listed), listed   # the key, as logs name it
    assert cli_main(["state", "cache", "clear", "--url", url, "--job", "calls", "--step", "items"]) == 0
    assert "cleared 1 cached answer(s) of calls step items" in capsys.readouterr().out
    assert run_job(job).exit_code == 0 and hits == ["/items", "/items"]
    job["steps"][0]["cache"] = {"scope": "store"}
    assert ("missing-key", "steps[0]") in {(i.code, i.path) for i in JOB_ENGINE.validate_job(job).issues}


def test_a_session_cached_call_step_is_called_once_for_every_pass_of_a_run(tmp_path, api):
    hits = []
    _counted(api, hits)
    job = _job(tmp_path, {"name": "items", "connection": "api", "cache": {},
                          "operation": {"path": "/items", "records": {"path": "data"}}},
               "SELECT '{{ config.account }}' AS account, count(*) AS n FROM items")
    job["connections"]["api"] = {"provider": "restapi", "http": {"base_url": api.url}}
    job["outputs"][0]["mode"] = "append"
    job["spec"] = {"config": {"accounts": {"type": "list", "items": "string", "default": ["a", "b", "c"]},
                              "account": {"type": "string", "lookup": {"from": "account"}}}}
    job["runtime"]["fan_out"] = {"over": "accounts", "as": "account", "concurrency": 3}
    job["runtime"]["state"]["scope"] = "account:{{ config.account }}"
    result = run_job(job)
    assert result.exit_code == 0, result.error
    assert _rows(tmp_path) == [("a", 2), ("b", 2), ("c", 2)] and hits == ["/items"]
    assert run_job(job).exit_code == 0 and hits == ["/items", "/items"]      # a new run: a new session


def test_a_call_step_with_sql_reads_records_and_keeps_its_shape_when_empty(tmp_path, api):
    api.routes[("GET", "/items")] = lambda request: (200, {"data": []})
    job = _job(tmp_path, {"name": "items", "connection": "api",
                          "operation": {"path": "/items", "records": {"path": "data"}},
                          "sql": "SELECT record->>'id' AS id FROM records"}, "SELECT id FROM items")
    job["connections"]["api"] = {"provider": "restapi", "http": {"base_url": api.url}}
    result = run_job(job)
    assert result.exit_code == 0, result.error
    assert _rows(tmp_path) == []


class VaultSession:
    def __init__(self, connection):
        self.connection = connection

    def read(self, operation, arguments, context):
        yield [{"id": 1, "token_seen": self.connection["token"] == "tok-1", "region": self.connection["region"]}]

    def close(self):
        self.connection = None


class VaultSourceAdapter:
    def open(self, connection, context):
        return VaultSession(connection)


def check_region(connection):
    return [] if connection["region"] in ("eu", "us") else ["region %r is not served" % connection["region"]]


# an SDK connector with a credential key and a value check on its resolved region
VAULT_API = ConnectorDefinition(
    name="vault_api", title="Vault API", family="test",
    connection=(Field("token", "string", required=True, secret=True), Field("region", "string", required=True)),
    operations=(Operation(service="items", method="list"),),
    adapters={"source": __name__ + ":VaultSourceAdapter"}, validator=__name__ + ":check_region")


@pytest.fixture
def vault_api():
    components.register(VAULT_API)
    yield
    components.unregister("vault_api")


def test_a_call_step_connection_is_rendered_and_checked_like_a_source_auth_block(tmp_path, vault_api):
    job = _job(tmp_path, {"name": "items", "connection": "vault", "operation": {"service": "items", "method": "list"}},
               "SELECT region, token_seen FROM items")
    job["spec"] = {"config": {"region": {"type": "string"}}, "secrets": {"token": {"type": "string"}}}
    job["connections"]["vault"] = {"provider": "vault_api", "token": "{{ secrets.token }}",
                                   "region": "{{ config.region }}"}
    result = run_job(job, config={"region": "eu"}, secrets={"token": "tok-1"})
    assert result.exit_code == 0, result.error
    assert _rows(tmp_path) == [("eu", True)]
    failed = run_job(dict(job, name="calls_mars"), config={"region": "mars"}, secrets={"token": "tok-1"})
    assert failed.exit_code == 1 and "region 'mars' is not served" in failed.error


def test_a_relative_source_is_found_next_to_the_job_only(tmp_path, monkeypatch, api):
    api.routes[("GET", "/rows")] = lambda request: (200, [{"id": 1}, {"id": 2}])
    source = tmp_path / "jobs" / "sources" / "demo"
    (source / "streams").mkdir(parents=True)
    (source / "source.yaml").write_text(yaml.safe_dump({
        "kind": "source", "name": "demo", "auth": {"provider": "restapi"}, "http": {"base_url": api.url}}))
    (source / "streams" / "rows.yaml").write_text(yaml.safe_dump({
        "requests": [{"name": "raw", "operation": {"path": "/rows"}}],
        "transform": {"mode": "page", "steps": [{"name": "rows", "select": "SELECT record->>'id' AS id FROM raw"}]},
        "export": {"rows": {"step": "rows", "primary_key": ["id"]}}}))
    job = _job(tmp_path, {"name": "rows", "source": "sources/demo", "stream": "rows"}, "SELECT id FROM rows")
    (tmp_path / "jobs" / "job.yaml").write_text(yaml.safe_dump(job))
    monkeypatch.chdir(tmp_path)
    assert run_job(str(tmp_path / "jobs" / "job.yaml")).exit_code == 0
    assert _rows(tmp_path) == [("1",), ("2",)]
    elsewhere = tmp_path / "jobs" / "deeper"
    elsewhere.mkdir()
    (elsewhere / "job.yaml").write_text(yaml.safe_dump(job))
    result = run_job(str(elsewhere / "job.yaml"))
    assert result.exit_code == 1 and "relative paths start at the job's folder" in result.error
    assert os.path.isdir(source)


def test_a_source_steps_today_is_the_batchs_day_in_the_jobs_time_zone(tmp_path, api):
    days = []
    api.routes[("GET", "/rows")] = lambda request: (days.append(request["params"]["day"]) or 200, [{"id": 1}])
    source = tmp_path / "source"
    (source / "streams").mkdir(parents=True)
    (source / "source.yaml").write_text(yaml.safe_dump({
        "kind": "source", "name": "demo", "auth": {"provider": "restapi"}, "http": {"base_url": api.url}}))
    (source / "streams" / "rows.yaml").write_text(yaml.safe_dump({
        "requests": [{"name": "raw", "operation": {"path": "/rows", "params": {"day": "{{ today }}"}}}],
        "transform": {"mode": "page", "steps": [{"name": "rows", "select": "SELECT record->>'id' AS id FROM raw"}]},
        "export": {"rows": {"step": "rows"}}}))
    job = _job(tmp_path, {"name": "rows", "source": str(source), "stream": "rows"}, "SELECT id FROM rows")
    for zone in ("Pacific/Kiritimati", "Pacific/Pago_Pago"):          # 25 hours apart: never the same day
        before = datetime.datetime.now(ZoneInfo(zone)).date().isoformat()
        result = run_job(dict(job, runtime=dict(job["runtime"], timezone=zone)))
        assert result.exit_code == 0, result.error
        assert days[-1] in (before, datetime.datetime.now(ZoneInfo(zone)).date().isoformat())
    assert days[0] != days[1]


def test_source_without_rows_uses_declared_export_columns(tmp_path, api):
    api.routes[("GET", "/rows")] = lambda request: (200, [])
    source = tmp_path / "source"
    (source / "streams").mkdir(parents=True)
    (source / "source.yaml").write_text(yaml.safe_dump({
        "kind": "source", "name": "demo", "auth": {"provider": "restapi"}, "http": {"base_url": api.url}}))
    (source / "streams" / "rows.yaml").write_text(yaml.safe_dump({
        "requests": [{"name": "raw", "operation": {"path": "/rows"}}],
        "transform": {"mode": "page", "steps": [{"name": "rows", "select": "SELECT record->>'id' AS id FROM raw"}]},
        "export": {"rows": {"step": "rows"}}}))
    job = _job(tmp_path, {"name": "rows", "source": str(source), "stream": "rows"}, "SELECT id FROM rows")
    result = run_job(job)
    assert result.exit_code == 0, result.error
    with duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True) as con:
        assert con.execute("DESCRIBE result").fetchall()[0][:2] == ("id", "VARCHAR")
    assert _rows(tmp_path) == []


def test_records_are_inserted_before_source_is_exhausted_and_batches_stay_bounded():
    total = 12017
    produced = [0]
    insert_points = []

    def records():
        for index in range(total):
            produced[0] += 1
            yield {"id": index}

    class TrackingConnection:
        def __init__(self, con):
            self.con = con

        def execute(self, query, parameters=None):
            if query.startswith("INSERT INTO"):
                insert_points.append(produced[0])
            return self.con.execute(query, parameters) if parameters is not None else self.con.execute(query)

    with duckdb.connect() as con:
        run = SimpleNamespace(session=SimpleNamespace(con=TrackingConnection(con)))
        _load_records(run, {"name": "items"}, records())
        assert con.execute("SELECT COUNT(*) FROM items").fetchone()[0] == total
    assert insert_points[0] < total
    previous_points = [0, *insert_points[:-1]]
    assert all(0 < point - previous <= 5000 for previous, point in zip(previous_points, insert_points, strict=True))


def test_an_empty_message_read_keeps_the_columns_of_the_established_schema():
    step = {"name": "arrivals", "service": "message"}
    with duckdb.connect() as con:
        run = SimpleNamespace(session=SimpleNamespace(con=con), carry={}, record_columns=None)
        _load_records(run, step, iter([{"topic": "t", "partition": 0, "offset": 8, "value": "a"}]))
        full = [row[0] for row in con.execute("DESCRIBE arrivals").fetchall()]
        assert "offset" in full and con.execute("SELECT COUNT(*) FROM arrivals").fetchone()[0] == 1
        _load_records(run, step, iter([]))                 # a batch that polled no messages
        empty = [row[0] for row in con.execute("DESCRIBE arrivals").fetchall()]
        assert empty == full and con.execute("SELECT COUNT(*) FROM arrivals").fetchone()[0] == 0


def test_each_partition_of_a_source_step_resumes_from_its_own_bookmarks(tmp_path, monkeypatch):
    started = []

    class Collected(list):
        partial = False

        def __init__(self, state):
            super().__init__()
            self.state = state

    class Runner:
        def __init__(self, source, config, secrets, **kwargs):
            self.account = config["account"]

        def collect(self, stream, state=None):
            started.append((self.account, state))
            return Collected({"cursor": self.account})

    monkeypatch.setattr(calls, "load_source", lambda path: {})       # the shared source-step code (jobs.calls)
    monkeypatch.setattr(calls, "plan_source", lambda source: SimpleNamespace(streams={}))
    monkeypatch.setattr(calls, "source_inputs", lambda source, config, secrets, today=None: (config, {}))
    monkeypatch.setattr(calls, "SourceRunner", Runner)
    step = {"name": "rows", "source": str(tmp_path), "stream": "rows",
            "partitions": [{"from": "accounts", "field": "a", "name": "account"}]}
    with duckdb.connect() as con:
        con.execute("CREATE TABLE accounts AS SELECT unnest(['A', 'B']) AS a")
        run = SimpleNamespace(session=SimpleNamespace(con=con), carry={}, pinned={}, secrets={},
                              allowed_connectors=None, base_dir=None, batch=None)
        for _ in range(2):
            assert list(steps._collect(run, step, steps.SOURCE)) == []
    assert started == [("A", None), ("B", None), ("A", {"cursor": "A"}), ("B", {"cursor": "B"})]
