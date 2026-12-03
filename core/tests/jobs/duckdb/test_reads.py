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

"""File reads: plain unions, the shared ingest planner compiled to SQL, dynamic paths, row indexes, quoting."""

import datetime
import logging
import zoneinfo

import duckdb

from streamwright.core.jobs.duckdb.engine import run_job
from streamwright.core.jobs.duckdb.plugin import JOB_ENGINE
from streamwright.core.jobs.duckdb.reads import build_projection, read_call
from streamwright.core.jobs.ingest import Group
from streamwright.core.jobs.state import open_sqlite


def _job(tmp_path, step, sql="SELECT * FROM raw"):
    return {"kind": "DuckDBJob", "name": "reads",
            "connections": {"lake": {"provider": "files", "roots": [str(tmp_path / "in")]},
                            "wh": {"provider": "duckdb", "path": str(tmp_path / "wh.duckdb")}},
            "steps": [dict({"name": "raw", "connection": "lake"}, **step), {"name": "shaped", "sql": sql}],
            "outputs": [{"name": "out", "connection": "wh", "step": "shaped", "table": "result", "mode": "overwrite"}],
            "runtime": {"state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True}}}


def _rows(tmp_path, query="SELECT * FROM result ORDER BY ALL"):
    with duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True) as con:
        cursor = con.execute(query)
        return [d[0] for d in cursor.description], cursor.fetchall()


def _write(tmp_path, name, text):
    path = tmp_path / "in" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


def test_build_projection_is_pure_and_quotes_everything():
    group = Group("p", ['Amount "usd"', "m_1"], [('Amount "usd"', "amount", "decimal(12,2)")], ["/a/x.csv"],
                  column_groups={"metrics": {"type": "long", "keep_nulls": False, "entries": [("m_1", "1")]}},
                  path_vars_spec=("/a/([^/]+)/", {"part": 1}))
    assert build_projection(group, ("row_no", 1)) == [
        'TRY_CAST("Amount ""usd""" AS DECIMAL(12,2)) AS "amount"',
        "map_from_entries(list_filter([{'key': '1', 'value': TRY_CAST(\"m_1\" AS BIGINT)}], "
        'lambda e: e.value IS NOT NULL)) AS "metrics"',
        'regexp_extract("filename", \'/a/([^/]+)/\', 1) AS "part"', '"filename"',
        'row_number() OVER (PARTITION BY "filename" ORDER BY "ordinality") - 1 + 1 AS "row_no"']


def test_plain_reads_union_files_by_name_with_a_per_file_row_index(tmp_path):
    _write(tmp_path, "a.csv", "id,amount\n1,10\n2,20\n")
    _write(tmp_path, "b.csv", "amount,id,extra\n30,3,x\n")
    result = run_job(_job(tmp_path, {"read": "csv", "path": "*.csv", "row_index": "row_id"},
                          "SELECT id, amount, extra, row_id FROM raw"))
    assert result.exit_code == 0, result.error
    assert _rows(tmp_path)[1] == [(1, 10, None, 0), (2, 20, None, 1), (3, 30, "x", 0)]


def test_row_index_false_adds_no_column(tmp_path):
    _write(tmp_path, "a.csv", "id\n1\n")
    assert run_job(_job(tmp_path, {"read": "csv", "path": "a.csv", "row_index": False})).exit_code == 0
    assert "_row_index" not in _rows(tmp_path)[0]


def test_mapped_reads_rename_type_fold_groups_extract_path_variables_and_reject(tmp_path):
    _write(tmp_path, "acme/x.csv", "Order ID,Amt,m_clicks,m_views\n7,1.5,3,\n")
    _write(tmp_path, "zed/y.csv", "Something,Else\n1,2\n")
    step = {"read": "csv", "path": "*/*.csv", "path_pattern": r"/in/(?P<partner>[^/]+)/",
            "columns": [{"header": "Order ID", "canonical": "order_id", "type": "bigint", "required": True},
                        {"header": "Amt", "canonical": "amount", "type": "double"}],
            "column_groups": [{"name": "metrics", "glob": "m_*", "type": "long", "strip_prefix": "m_"}]}
    result = run_job(_job(tmp_path, step, "SELECT order_id, amount, metrics, partner FROM raw"))
    assert result.exit_code == 0, result.error
    assert _rows(tmp_path)[1] == [(7, 1.5, {"clicks": 3}, "acme")]


def test_a_dynamic_path_reads_the_files_an_earlier_step_lists_and_quotes_them(tmp_path):
    path = _write(tmp_path, "it's.csv", "id\n1\n")
    job = _job(tmp_path, {"read": "csv", "path": "{{ arrivals.uri }}"})
    job["steps"].insert(0, {"name": "arrivals", "sql": "SELECT %s AS uri UNION ALL SELECT NULL" %
                            ("'%s'" % str(path).replace("'", "''"))})
    assert run_job(job).exit_code == 0
    assert _rows(tmp_path)[1] == [(1,)]


def test_a_dynamic_path_reference_may_be_written_without_spaces(tmp_path):
    path = _write(tmp_path, "a.csv", "id\n1\n")
    job = _job(tmp_path, {"read": "csv", "path": " {{arrivals.uri}} "})
    job["steps"].insert(0, {"name": "arrivals", "sql": "SELECT '%s' AS uri" % path})
    result = run_job(job)
    assert result.exit_code == 0, result.error
    assert _rows(tmp_path)[1] == [(1,)]


def test_an_empty_dynamic_path_keeps_the_declared_shape(tmp_path):
    job = _job(tmp_path, {"read": "csv", "path": "{{ arrivals.uri }}", "row_index": "n",
                          "columns": [{"header": "Id", "canonical": "id", "type": "int"}]},
               "SELECT id, n, filename FROM raw")
    job["steps"].insert(0, {"name": "arrivals", "sql": "SELECT 'x' AS uri WHERE false"})
    assert run_job(job).exit_code == 0
    assert _rows(tmp_path) == (["id", "n", "filename"], [])


def test_a_path_outside_the_roots_fails_the_batch(tmp_path):
    (tmp_path / "in").mkdir()
    result = run_job(_job(tmp_path, {"read": "csv", "path": "../secret.csv"}))
    assert result.exit_code == 1 and "may not contain '..'" in result.error


def test_shared_option_names_are_translated_for_duckdb_not_left_to_its_aliases():
    # DuckDB 1.5 has no `delimiter` alias (2.0 does): every reader translates the shared vocabulary itself
    assert read_call("csv", ["a.csv"], {"delimiter": ";", "header": True}) == \
        "read_csv(['a.csv'], delim=';', header=true) WITH ORDINALITY"
    assert "delim='\\t'" not in read_call("tsv", ["a.tsv"], {"delimiter": "|"})


def _day(back, zone="UTC"):
    return (datetime.datetime.now(zoneinfo.ZoneInfo(zone)) - datetime.timedelta(days=back)).strftime("%Y%m%d")


def test_a_days_window_reads_only_its_days_folders_and_a_missing_day_is_empty(tmp_path, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.duckdb")
    for back, value in ((0, 1), (2, 3), (5, 6)):                  # yesterday has no folder; day 5 is outside
        _write(tmp_path, "conv/%s/feed.csv" % _day(back), "id\n%d\n" % value)
    step = {"read": "csv", "path": "conv/{day:%Y%m%d}/*.csv", "days": {"last": 3}}
    result = run_job(_job(tmp_path, step, "SELECT id FROM raw"))
    assert result.exit_code == 0, result.error
    assert _rows(tmp_path)[1] == [(1,), (3,)]
    yesterday = datetime.datetime.strptime(_day(1), "%Y%m%d").date().isoformat()
    assert "step raw: no file for %s (conv/%s/*.csv)" % (yesterday, _day(1)) in caplog.text


def test_newest_folders_read_the_folders_whose_names_sort_last(tmp_path):
    for folder, value in (("20250101", 1), ("20261126", 2), ("20261128", 3), ("tmp", 9)):
        _write(tmp_path, "conv/%s/feed.csv" % folder, "id\n%d\n" % value)
    step = {"read": "csv", "path": "conv/{folder}/*.csv", "folders": {"newest": 2, "match": r"\d{8}"}}
    assert run_job(_job(tmp_path, step, "SELECT id FROM raw")).exit_code == 0
    assert _rows(tmp_path)[1] == [(2,), (3,)]


def test_on_missing_skip_leaves_out_a_path_that_matches_nothing_and_error_is_the_default(tmp_path, caplog):
    _write(tmp_path, "a.csv", "id\n1\n")
    step = {"read": "csv", "path": "nope/*.csv"}
    failed = run_job(_job(tmp_path, step))
    assert failed.exit_code == 1 and "No files found" in failed.error     # a plain read fails, as before
    assert run_job(_job(tmp_path, dict(step, on_missing="skip"))).exit_code == 0
    assert _rows(tmp_path) == (["filename"], [])
    assert "no file matches 'nope/*.csv'; skipping it (on_missing: skip)" in caplog.text
    planned = dict(step, columns=[{"header": "id", "canonical": "id", "type": "int"}])
    assert run_job(_job(tmp_path, planned)).exit_code == 0                # a planned read skips it, as before
    failed = run_job(_job(tmp_path, dict(planned, on_missing="error")))
    assert failed.exit_code == 1 and "no file matches 'nope/*.csv' (on_missing: error)" in failed.error


def test_runtime_timezone_sets_today_the_sql_session_and_the_paths_dates(tmp_path):
    zone = "Pacific/Kiritimati"                                      # UTC+14: often a day ahead of UTC
    _write(tmp_path, "conv/%s/feed.csv" % _day(0, zone), "id\n1\n")
    job = _job(tmp_path, {"read": "csv", "path": "conv/{today:%Y%m%d}/*.csv"},
               "SELECT id, current_date::VARCHAR AS sql_day, '{{ config.day }}' AS config_day FROM raw")
    job["spec"] = {"config": {"day": {"type": "date", "default": "today"}}}
    job["runtime"]["timezone"] = zone
    result = run_job(job)
    assert result.exit_code == 0, result.error
    today = datetime.datetime.now(zoneinfo.ZoneInfo(zone)).date().isoformat()
    assert _rows(tmp_path)[1] == [(1, today, today)]
    batch = open_sqlite(str(tmp_path / "state.db")).find_batches(job_name="reads", limit=1)[0]
    assert batch["manifest"]["timezone"] == zone
    job["runtime"]["timezone"] = "Mars/Base"
    assert any("unknown time zone 'Mars/Base'" in issue.message for issue in JOB_ENGINE.validate_job(job).issues)
