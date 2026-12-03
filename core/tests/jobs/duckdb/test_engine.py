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

"""DuckDBJob runs through the shared Runner: state in the job's own catalog, replay, job keys, limits, redaction."""

import datetime
import io
import logging
import os
import sqlite3
import zoneinfo
from types import MappingProxyType

import duckdb
import pytest
import yaml

from streamwright.core.jobs.duckdb import loading
from streamwright.core.jobs.duckdb.adapter import BUILT_IN_ADAPTERS, ProviderAdapter
from streamwright.core.jobs.duckdb.engine import JobInvalidError, run_job
from streamwright.core.jobs.fields import Field
from streamwright.core.jobs.state import open_sqlite
from streamwright.core.runtime.logs import LogSetup
from streamwright.core.sql.quote import sql_string

EXAMPLE = os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "examples", "files", "jobs", "orders",
                       "sync.yaml")
SECRET = "pa'ss-SECRET-123"


def _overlay(tmp_path, **runtime):
    path = tmp_path / "overlay.yaml"
    path.write_text(yaml.safe_dump({"connections": {"analytics_warehouse": {"path": str(tmp_path / "wh.duckdb")},
                                                    "lake_export": {"roots": [str(tmp_path / "lake")]}},
                                    "runtime": dict({"state": {"connection": "analytics_warehouse",
                                                               "apply_migrations": True}}, **runtime)}))
    return str(path)


def test_the_example_runs_twice_with_its_state_in_its_own_warehouse(tmp_path):
    seen = []
    for _ in range(2):
        result = run_job(EXAMPLE, overlays=[_overlay(tmp_path)], config={"min_amount_usd": "20"})
        assert result.exit_code == 0, result.error
        assert len(result.batches) == 1 and result.batches[0].startswith("files_orders_sync-")
        assert result.outputs == {"warehouse_fact_orders": 5, "country_lake_export": 5}
        seen.extend(result.batches)
    assert seen[0] < seen[1]                                               # the job's numbers only grow
    with duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True) as con:
        assert con.execute("SELECT count(*) FROM main.fact_orders").fetchall() == [(5,)]
        assert con.execute("SELECT status FROM streamwright.sw_jobs ORDER BY sequence").fetchall() == [
            ("completed",), ("completed",)]


def _two_outputs(tmp_path, fail_second):
    second = "SELECT * FROM missing_table" if fail_second else "SELECT 2 AS id"
    return {"kind": "DuckDBJob", "name": "replay",
            "connections": {"wh": {"provider": "duckdb", "path": str(tmp_path / "wh.duckdb")}},
            "steps": [{"name": "data", "sql": "SELECT 1 AS id"}],
            "outputs": [{"name": "first", "connection": "wh", "step": "data", "table": "a", "mode": "append"},
                        {"name": "second", "connection": "wh", "sql": second, "table": "b", "mode": "overwrite"}],
            "runtime": {"state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True}}}


def test_a_retry_skips_outputs_that_have_a_receipt(tmp_path):
    with pytest.raises(JobInvalidError):                       # an unknown step is rejected before anything runs
        run_job(dict(_two_outputs(tmp_path, True), steps=[{"name": "data", "sql": "SELECT 1 AS id"}],
                     outputs=[{"name": "first", "connection": "wh", "step": "nope", "table": "a", "mode": "append"}]))
    failed = run_job(_two_outputs(tmp_path, True))
    assert failed.exit_code == 1 and "missing_table" in failed.error
    store = open_sqlite(str(tmp_path / "state.db"))
    lease = store.acquire_lease("replay", "operator", 60)
    assert store.retry_batch(lease, failed.batches[0]) == "processing"
    store.release_lease(lease)
    resumed = run_job(_two_outputs(tmp_path, False), resume_only=True)
    assert resumed.exit_code == 0 and resumed.outputs == {"first": 1, "second": 1}
    with duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True) as con:
        assert con.execute("SELECT count(*) FROM a").fetchall() == [(1,)]         # appended once, not twice


def test_a_job_key_runs_once(tmp_path):
    job = _two_outputs(tmp_path, False)
    job["runtime"]["state"]["job_key"] = "2026-11-01"
    assert len(run_job(job).batches) == 1
    again = run_job(job)
    assert again.exit_code == 0 and again.batches == []


def test_a_sql_step_reads_a_database_connection_it_names_as_a_catalog(tmp_path):
    with duckdb.connect(str(tmp_path / "wh.duckdb")) as con:
        con.execute("CREATE TABLE orders AS SELECT 1 AS id, 9.5 AS amount")
    job = {"kind": "DuckDBJob", "name": "catalogs",
           "connections": {"wh": {"provider": "duckdb", "path": str(tmp_path / "wh.duckdb")},
                           "out": {"provider": "duckdb", "path": str(tmp_path / "out.duckdb")}},
           "steps": [{"name": "big", "sql": "SELECT o.* FROM wh.main.orders AS o"}],     # no step names wh
           "outputs": [{"name": "o", "connection": "out", "step": "big", "table": "copied", "mode": "overwrite"}],
           "runtime": {"state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True}}}
    result = run_job(job)
    assert result.exit_code == 0 and result.outputs == {"o": 1}, result.error


def test_batch_id_and_ts_are_quoted_literals_in_the_sql_of_steps_and_outputs(tmp_path):
    job = {"kind": "DuckDBJob", "name": "stamped",
           "connections": {"out": {"provider": "duckdb", "path": str(tmp_path / "out.duckdb")}},
           "steps": [{"name": "s", "sql": "SELECT {{ batch.id }} AS id"}],
           "outputs": [{"name": "o", "connection": "out", "table": "t", "mode": "overwrite",
                        "sql": "SELECT id, {{batch.ts}}::TIMESTAMPTZ IS NOT NULL AS stamped FROM s"}],
           "runtime": {"state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True}}}
    result = run_job(job)
    assert result.exit_code == 0
    with duckdb.connect(str(tmp_path / "out.duckdb")) as con:
        assert con.execute("SELECT * FROM t").fetchall() == [(result.batches[0], True)]


@pytest.mark.parametrize("zone", ["Pacific/Kiritimati", "Pacific/Pago_Pago"])     # 25 hours apart
def test_runtime_timezone_may_take_a_config_input_so_each_run_has_its_own_day(tmp_path, zone):
    job = {"kind": "DuckDBJob", "name": "zoned",
           "spec": {"config": {"tz": {"type": "string", "default": "UTC"},
                               "day": {"type": "date", "default": "today"}}},
           "connections": {"out": {"provider": "duckdb", "path": str(tmp_path / "out.duckdb")}},
           "steps": [{"name": "s", "sql": "SELECT '{{ config.day }}' AS day, current_setting('TimeZone') AS zone"}],
           "outputs": [{"name": "o", "connection": "out", "step": "s", "table": "t", "mode": "overwrite"}],
           "runtime": {"timezone": "{{ config.tz }}",
                       "state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True}}}
    today = datetime.datetime.now(zoneinfo.ZoneInfo(zone)).date().isoformat()
    assert run_job(job, config={"tz": zone}).exit_code == 0
    with duckdb.connect(str(tmp_path / "out.duckdb")) as con:
        assert con.execute("SELECT * FROM t").fetchall() == [(today, zone)]
    job["spec"]["config"]["tz"]["type"] = "integer"
    with pytest.raises(JobInvalidError, match=r"runtime\.timezone: expected text"):
        run_job(job, config={"tz": 1})


def test_the_timeout_stops_the_run_and_fails_the_batch(tmp_path):
    job = _two_outputs(tmp_path, False)
    job["steps"][0] = {"name": "data", "materialize": "table",
                       "sql": "SELECT count(*) AS id FROM range(100000000) a, range(1000) b"}
    job["runtime"]["timeout_seconds"] = 1
    result = run_job(job)
    assert result.exit_code == 1 and "INTERRUPT" in result.error.upper()


class LeakyAdapter(ProviderAdapter):
    """A driver that echoes its credential in errors (the path of a missing file)."""
    provider = "leaky"
    connection_fields = MappingProxyType({"folder": Field("string", required=True)})
    secret_keys = ("folder",)
    reads = MappingProxyType({"csv": ("path",)})

    def compile_read(self, context, step):
        return "SELECT * FROM read_csv(%s)" % sql_string(os.path.join(context.connection["folder"], step["path"]))


def test_secret_values_are_redacted_from_errors_state_and_logs(tmp_path, caplog, monkeypatch):
    monkeypatch.setattr(loading, "BUILT_IN_ADAPTERS", MappingProxyType(dict(BUILT_IN_ADAPTERS, leaky=LeakyAdapter)))
    job = {"kind": "DuckDBJob", "name": "leaky",
           "spec": {"secrets": {"folder": {"type": "string"}}},
           "connections": {"lake": {"provider": "leaky", "folder": "{{ secrets.folder }}"},
                           "wh": {"provider": "duckdb", "path": ":memory:"}},
           "steps": [{"name": "raw", "connection": "lake", "read": "csv", "path": "missing.csv"}],
           "outputs": [{"name": "o", "connection": "wh", "step": "raw", "table": "t", "mode": "overwrite"}],
           "runtime": {"state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True}}}
    with caplog.at_level(logging.INFO):
        result = run_job(job, secrets={"folder": str(tmp_path / SECRET)})
    with sqlite3.connect(str(tmp_path / "state.db")) as con:
        stored = con.execute("SELECT error_message FROM sw_jobs").fetchone()[0]
    assert result.exit_code == 1
    for text in (result.error, stored, caplog.text):
        assert "SECRET-123" not in text
    assert "***" in stored


def test_engine_itemized_multi_resource_pruning_rewrites_query_and_executes(tmp_path):
    state_file = str(tmp_path / "state.db")
    wh_file = str(tmp_path / "wh.duckdb")
    job = {
        "kind": "DuckDBJob",
        "name": "prune_job",
        "spec": {
            "config": {
                "client": {"type": "string", "default": "clientA"},
                "accounts": {"type": "string", "default": "1,2,3"},
            },
        },
        "connections": {"wh": {"provider": "duckdb", "path": wh_file}},
        "steps": [{"name": "s", "sql": "SELECT '{{ config.accounts }}' AS processed"}],
        "outputs": [{"name": "o", "connection": "wh", "step": "s", "table": "processed_accounts", "mode": "overwrite"}],
        "runtime": {
            "state": {
                "sqlite": state_file,
                "apply_migrations": True,
                "lock": {
                    "each": "{{ config.accounts }}",
                    "token": "{{ config.client }}:{{ item }}",
                    "policy": "prune",
                },
            },
        },
    }

    # Pre-lock clientA:2
    store = open_sqlite(state_file)
    store.initialize()
    lease_2 = store.acquire_lease("prune_job", "other_worker", 300, tokens=("clientA:2",))

    result = run_job(job, config={"client": "clientA", "accounts": "1,2,3"})
    assert result.exit_code == 0
    assert result.outputs == {"o": 1}

    with duckdb.connect(wh_file, read_only=True) as con:
        rows = con.execute("SELECT processed FROM processed_accounts").fetchall()
        assert rows == [("1,3",)]

    store.release_lease(lease_2)


def test_engine_itemized_multi_resource_disjoint_runs_concurrently(tmp_path):
    state_file = str(tmp_path / "state.db")
    wh_file = str(tmp_path / "wh.duckdb")
    job = {
        "kind": "DuckDBJob",
        "name": "multi_run_job",
        "spec": {
            "config": {
                "client": {"type": "string", "default": "clientA"},
                "accounts": {"type": "string", "default": "1,2"},
            },
        },
        "connections": {"wh": {"provider": "duckdb", "path": wh_file}},
        "steps": [{"name": "s", "sql": "SELECT '{{ config.accounts }}' AS processed"}],
        "outputs": [{"name": "o", "connection": "wh", "step": "s", "table": "processed_accounts", "mode": "append"}],
        "runtime": {
            "state": {
                "sqlite": state_file,
                "apply_migrations": True,
                "lock": {
                    "each": "{{ config.accounts }}",
                    "token": "{{ config.client }}:{{ item }}",
                    "policy": "fail",
                },
            },
        },
    }

    store = open_sqlite(state_file)
    store.initialize()
    # Acquire tokens 1 and 2
    lease_1_2 = store.acquire_lease("multi_run_job", "worker_1", 300, tokens=("clientA:1", "clientA:2"))

    # Disjoint accounts 3 and 4 should run concurrently without issue
    result = run_job(job, config={"client": "clientA", "accounts": "3,4"})
    assert result.exit_code == 0
    assert result.outputs == {"o": 1}

    # Overlapping accounts 2 and 5: busy under policy "fail" (exit 75, run it again later)
    result_conflict = run_job(job, config={"client": "clientA", "accounts": "2,5"})
    assert result_conflict.exit_code == 75 and result_conflict.lease_held
    assert "lease is held" in result_conflict.error

    store.release_lease(lease_1_2)



@pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG])
def test_streamwright_sql_logs_each_statement_and_the_sql_only_at_debug(tmp_path, level):
    stream = io.StringIO()
    setup = LogSetup(None, "text", [("streamwright.sql", level)], None, stream=stream)
    try:
        assert run_job(EXAMPLE, overlays=[_overlay(tmp_path)], config={"min_amount_usd": "20"}).exit_code == 0
    finally:
        setup.close()
    lines = [line for line in stream.getvalue().splitlines() if " streamwright.sql" in line]
    step = next(line for line in lines if "step=high_value_orders" in line)
    assert "job: CREATE OR REPLACE TEMP VIEW high_value_orders, " in step
    assert any(" streamwright.sql.state " in line and "state: INSERT INTO " in line for line in lines)   # the store's
    rendered = 'AS SELECT * FROM harmonized_orders WHERE amount_usd >= 20'    # {{ config.min_amount_usd }}, rendered
    assert (rendered in step) == (level == logging.DEBUG)
    assert all((" DEBUG " in line) == (level == logging.DEBUG) for line in lines)


def test_the_state_stores_sql_lines_can_be_hidden_on_their_own(tmp_path):
    stream = io.StringIO()
    setup = LogSetup(None, "text", [("streamwright.sql", logging.INFO), ("streamwright.sql.state", logging.WARNING)],
                     None, stream=stream)
    try:
        assert run_job(EXAMPLE, overlays=[_overlay(tmp_path)], config={"min_amount_usd": "20"}).exit_code == 0
    finally:
        setup.close()
    text = stream.getvalue()
    assert "job: CREATE OR REPLACE TEMP TABLE harmonized_orders" in text
    assert "streamwright.sql.state" not in text and "state: " not in text
