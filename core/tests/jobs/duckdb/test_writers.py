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

"""Table and file writes of the built-in adapters."""

import json
import os
import re

import duckdb
import pytest
import yaml

from streamwright.core.jobs.duckdb.cli import main
from streamwright.core.jobs.duckdb.engine import JobInvalidError, run_job

ROWS = "SELECT * FROM (VALUES (1, 'US', 'a'), (2, 'CA', 'b'), (3, 'US', 'c')) t(id, country, v)"


def _job(tmp_path, output, sql=ROWS):
    return {"kind": "DuckDBJob", "name": "writes",
            "connections": {"wh": {"provider": "duckdb", "path": str(tmp_path / "wh.duckdb")},
                            "lake": {"provider": "files", "roots": [str(tmp_path / "lake")]}},
            "steps": [{"name": "data", "sql": sql}],
            "outputs": [dict({"name": "out", "step": "data"}, **output)],
            "runtime": {"state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True}}}


def _query(tmp_path, sql):
    with duckdb.connect(str(tmp_path / "wh.duckdb"), read_only=True) as con:
        return con.execute(sql).fetchall()


def _run(job):
    result = run_job(job)
    assert result.exit_code == 0, result.error
    return result


def test_table_merge_upserts_on_the_primary_key_every_run(tmp_path):
    output = {"connection": "wh", "table": "sales.facts", "mode": "merge", "primary_key": ["id"]}
    with duckdb.connect(str(tmp_path / "wh.duckdb")) as con:
        con.execute("CREATE SCHEMA sales")
    _run(_job(tmp_path, output))
    _run(_job(tmp_path, output, "SELECT 1 AS id, 'GB' AS country, 'z' AS v"))
    assert _query(tmp_path, "SELECT * FROM sales.facts ORDER BY id") == [(1, "GB", "z"), (2, "CA", "b"), (3, "US", "c")]


@pytest.mark.parametrize("existing", [False, True])
def test_a_merge_refuses_data_that_repeats_a_primary_key(tmp_path, existing):
    output = {"connection": "wh", "table": "facts", "mode": "merge", "primary_key": ["id", "country"]}
    if existing:
        _run(_job(tmp_path, output))
    result = run_job(_job(tmp_path, output, "SELECT * FROM (VALUES (1, 'US', 'x'), (1, 'US', 'y'), (4, 'FR', 'z'), "
                                            "(4, 'FR', 'w')) t(id, country, v)"))
    assert result.exit_code != 0
    assert "primary_key (id, country) is not unique in the data: (" in str(result.error)
    assert "is in 2 rows; a merge needs one row per key" in str(result.error)
    if existing:                                                                    # nothing written
        assert _query(tmp_path, "SELECT * FROM facts ORDER BY id") == [(1, "US", "a"), (2, "CA", "b"), (3, "US", "c")]
    else:
        assert _query(tmp_path, "SELECT count(*) FROM information_schema.tables WHERE table_name = 'facts'") == [(0,)]


def test_table_append_adds_by_name_and_overwrite_rewrites(tmp_path):
    _run(_job(tmp_path, {"connection": "wh", "table": "t", "mode": "append"}))
    _run(_job(tmp_path, {"connection": "wh", "table": "t", "mode": "append"},
              "SELECT 'x' AS v, 'FR' AS country, 9 AS id"))
    assert _query(tmp_path, "SELECT count(*), max(id) FROM t") == [(4, 9)]
    _run(_job(tmp_path, {"connection": "wh", "table": "t", "mode": "overwrite"}, "SELECT 5 AS id"))
    assert _query(tmp_path, "SELECT * FROM t") == [(5,)]


def test_split_by_writes_one_named_file_per_split_and_keeps_the_column(tmp_path):
    output = {"connection": "lake", "path": "export", "format": "csv", "mode": "overwrite", "split_by": ["country"],
              "file_name": "sales_{country}_{seq}.csv"}
    _run(_job(tmp_path, output))
    folder = tmp_path / "lake" / "export"
    assert sorted(os.listdir(folder)) == ["sales_CA_00001.csv", "sales_US_00002.csv"]
    assert (folder / "sales_US_00002.csv").read_text().splitlines() == ["id,country,v", "1,US,a", "3,US,c"]


def test_the_run_reports_and_logs_the_files_it_wrote(tmp_path, caplog, capsys):
    output = {"connection": "lake", "path": "export", "format": "csv", "mode": "overwrite", "split_by": ["country"],
              "file_name": "sales_{country}_{seq}.csv"}
    folder = tmp_path / "lake" / "export"
    files = [str(folder / "sales_CA_00001.csv"), str(folder / "sales_US_00002.csv")]
    with caplog.at_level("INFO", logger="streamwright.duckdb"):
        result = _run(_job(tmp_path, output))
    assert result.locations == {"out": files}
    assert [record.path for record in caplog.records if getattr(record, "event", None) == "output_file"] == files
    assert "output out: wrote %s" % files[0] in caplog.text

    job = tmp_path / "job.yaml"
    job.write_text(yaml.safe_dump(_job(tmp_path, {"connection": "lake", "path": "one.csv", "format": "csv",
                                                  "mode": "overwrite"})))
    assert main(["run", str(job)]) == 0
    assert "3 rows -> %s" % (tmp_path / "lake" / "one.csv") in capsys.readouterr().err   # the run's recap line


def test_the_run_summary_is_written_whatever_the_outcome(tmp_path, capsys):
    job = tmp_path / "job.yaml"
    output = {"connection": "lake", "path": "one.csv", "format": "csv", "mode": "error"}
    job.write_text(yaml.safe_dump(_job(tmp_path, output)))
    summary = tmp_path / "summary.json"
    assert main(["run", str(job), "--summary", str(summary)]) == 0
    written = json.loads(summary.read_text())
    assert written["status"] == "ok" and written["job"] == "writes" and len(written["job_ids"]) == 1
    assert written["outputs"] == [{"name": "out", "rows": 3, "files": [str(tmp_path / "lake" / "one.csv")],
                                   "already_committed": False}]
    assert main(["run", str(job), "--summary", str(summary)]) == 1  # mode error: the file exists already
    failed = json.loads(summary.read_text())
    assert failed["status"] == "failed" and "output exists already" in failed["error"]
    assert main(["run", str(job), "--summary", str(tmp_path / "missing" / "s.json")]) == 2
    assert "the folder" in capsys.readouterr().err


def test_a_bare_summary_is_logged(tmp_path, capsys, caplog):
    job = tmp_path / "job.yaml"
    job.write_text(yaml.safe_dump(_job(tmp_path, {"connection": "lake", "path": "one.csv", "format": "csv",
                                                  "mode": "overwrite"})))
    with caplog.at_level("INFO", logger="streamwright.duckdb"):
        assert main(["run", str(job), "--summary"]) == 0
    line = next(record for record in caplog.records if getattr(record, "event", None) == "run_summary")
    summary = json.loads(line.getMessage().partition("run summary: ")[2])  # one line of compact JSON
    assert summary["status"] == "ok" and summary["outputs"][0]["rows"] == 3
    end = next(record for record in caplog.records if getattr(record, "event", None) == "run_end")
    assert end.status == "ok" and end.outputs == {"out": 3} and end.getMessage().startswith("job writes finished")
    assert capsys.readouterr().out == ""                      # a run logs; stdout is for what is asked (--dry-run)


def test_file_name_without_split_by_names_the_one_file_in_its_folder(tmp_path):
    output = {"connection": "lake", "path": "export", "format": "csv", "mode": "overwrite",
              "layout": "{today:%Y/%m}", "file_name": "sales_{today:%Y%m%d}_{batch_id}.csv"}
    _run(_job(tmp_path, output))
    files = [os.path.relpath(os.path.join(root, name), tmp_path / "lake" / "export")
             for root, _, names in os.walk(tmp_path / "lake" / "export") for name in names]
    assert len(files) == 1 and files[0].startswith("20") and "/sales_20" in files[0]
    assert (tmp_path / "lake" / "export" / files[0]).read_text().splitlines()[0] == "id,country,v"


def test_tsv_and_jsonl_are_written_as_the_catalog_formats_say(tmp_path):
    _run(_job(tmp_path, {"connection": "lake", "path": "one.tsv", "format": "tsv", "mode": "overwrite"}))
    assert (tmp_path / "lake" / "one.tsv").read_text().splitlines()[:2] == ["id\tcountry\tv", "1\tUS\ta"]
    _run(_job(tmp_path, {"connection": "lake", "path": "one.jsonl", "format": "jsonl", "mode": "overwrite"}))
    assert (tmp_path / "lake" / "one.jsonl").read_text().splitlines()[0] == '{"id":1,"country":"US","v":"a"}'


def test_mode_error_refuses_to_overwrite(tmp_path):
    output = {"connection": "lake", "path": "one.parquet", "format": "parquet", "mode": "error"}
    _run(_job(tmp_path, output))
    result = run_job(_job(tmp_path, output))
    assert result.exit_code == 1 and "output exists already" in result.error


def test_partition_by_writes_hive_folders(tmp_path):
    _run(_job(tmp_path, {"connection": "lake", "path": "hive", "format": "parquet", "mode": "overwrite",
                         "partition_by": ["country"]}))
    assert sorted(os.listdir(tmp_path / "lake" / "hive")) == ["country=CA", "country=US"]


@pytest.mark.parametrize("output", [
    {"connection": "lake", "path": "x.csv", "format": "csv", "mode": "append"},
    {"connection": "wh", "table": "t", "mode": "merge"},
    {"connection": "wh", "table": "t", "mode": "overwrite", "split_by": ["id"]},
    {"connection": "lake", "path": "x", "format": "csv", "mode": "overwrite", "file_name": "x_{country}.csv"},
    {"connection": "lake", "path": "x", "format": "csv", "mode": "overwrite", "layout": "{today}"},
])
def test_outputs_a_writer_cannot_honour_are_rejected_before_running(tmp_path, output):
    with pytest.raises(JobInvalidError):
        run_job(_job(tmp_path, output))


def _respond(tmp_path, *outputs, **output):
    job = _job(tmp_path, {"connection": "lake", "path": "one.csv", "format": "csv", "mode": "error"})
    job["connections"]["caller"] = {"provider": "response"}
    response = {key: value for key, value in dict({"name": "back", "connection": "caller", "step": "data"},
                                                  **output).items() if value is not None}
    job["outputs"] = [response, *outputs, *job["outputs"]]
    return job


def test_a_response_output_returns_its_rows_in_order_up_to_max_rows_and_stores_none(tmp_path):
    result = _run(_respond(tmp_path, {"name": "count", "connection": "caller", "sql": "SELECT count(*) AS n FROM data"},
                           step=None, sql="SELECT id, country FROM data ORDER BY id DESC", max_rows=2))
    assert result.responses == {
        "back": {"rows": [{"id": 3, "country": "US"}, {"id": 2, "country": "CA"}], "total": 3, "complete": False,
                 "truncated": True},
        "count": {"rows": [{"n": 3}], "total": 1, "complete": True, "truncated": False}}
    assert result.outputs == {"back": 3, "count": 1, "out": 3} and set(result.locations) == {"out"}
    with duckdb.connect() as con:                     # the receipts hold the counts, never the rows
        details = con.execute("SELECT string_agg(details, ' ') FROM sqlite_scan(?, 'sw_receipts')",
                              [str(tmp_path / "state.db")]).fetchone()[0]
    assert '"rows": 3' in details and "CA" not in details


def test_a_resumed_batch_computes_its_responses_again(tmp_path):
    (tmp_path / "lake").mkdir()
    (tmp_path / "lake" / "one.csv").write_text("taken")               # mode error: the file output fails
    job = _respond(tmp_path)
    first = run_job(job)
    assert first.exit_code == 1 and first.responses["back"]["total"] == 3
    (tmp_path / "lake" / "one.csv").unlink()
    again = run_job(job, failed_job_policy="retry", resume_only=True)
    assert again.exit_code == 0 and again.batches == first.batches    # the same batch, resumed
    assert again.responses["back"]["rows"][0] == {"id": 1, "country": "US", "v": "a"}


def test_response_values_are_redacted_and_written_as_json_lines(tmp_path, capsys):
    job = _respond(tmp_path, step=None, sql="SELECT id, 'key=tok-s3cr3t' AS token, DATE '2026-11-28' AS day "
                                            "FROM data ORDER BY id LIMIT 1")            # a secret's value in the data
    job["spec"] = {"secrets": {"token": {"type": "string"}}}
    path = tmp_path / "job.yaml"
    path.write_text(yaml.safe_dump(job))
    rows, summary = tmp_path / "rows.jsonl", tmp_path / "summary.json"
    os.environ["STREAMWRIGHT_SECRET_TOKEN"] = "tok-s3cr3t"
    try:
        assert main(["run", str(path), "--response", str(rows), "--summary", str(summary)]) == 0
    finally:
        del os.environ["STREAMWRIGHT_SECRET_TOKEN"]
    assert [json.loads(line) for line in rows.read_text().splitlines()] == [
        {"output": "back", "row": {"id": 1, "token": "key=***", "day": "2026-11-28"}}]
    assert json.loads(summary.read_text())["responses"]["back"]["total"] == 1
    assert "tok-s3cr3t" not in summary.read_text()
    assert main(["run", str(path), "--response", str(tmp_path / "missing" / "rows.jsonl")]) == 2
    assert "--response" in capsys.readouterr().err


@pytest.mark.parametrize("output,text", [
    ({"connection": "caller", "mode": "append"}, "response outputs take no `mode`: nothing is written"),
    ({"connection": "caller", "path": "x.csv"}, "response outputs do not use `path`"),
    ({"connection": "caller", "max_rows": 0}, "max_rows"),
    ({"connection": "wh", "table": "t", "mode": "append", "max_rows": 5}, "table writes do not use `max_rows`"),
])
def test_response_outputs_take_only_their_keys(tmp_path, output, text):
    job = _job(tmp_path, output)
    job["connections"]["caller"] = {"provider": "response"}
    with pytest.raises(JobInvalidError, match=re.escape(text)):
        run_job(job)


def test_response_values_that_json_cannot_hold_are_null(tmp_path):
    sql = "SELECT 1 / 0 AS ratio, 0 / 0 AS empty, [1.5, 'inf'::DOUBLE] AS xs"
    result = _run(_respond(tmp_path, step=None, sql=sql))
    assert result.responses["back"]["rows"] == [{"ratio": None, "empty": None, "xs": [1.5, None]}]


def test_a_named_run_answers_only_for_the_batches_it_made(tmp_path):
    (tmp_path / "lake").mkdir()
    (tmp_path / "lake" / "one.csv").write_text("taken")               # the first request's file output fails
    job = _respond(tmp_path)
    assert run_job(job, run_id="run_a").exit_code == 1
    (tmp_path / "lake" / "one.csv").unlink()
    other = run_job(job, run_id="run_b", failed_job_policy="retry", resume_only=True)
    assert other.exit_code == 0 and len(other.batches) == 1            # it finished run_a's batch ...
    assert other.responses == {} and other.locations == {}            # ... and shows its caller none of it
    (tmp_path / "lake" / "one.csv").unlink()
    again = run_job(job, run_id="run_a")                               # a new batch of its own: answered
    assert again.exit_code == 0 and again.responses["back"]["total"] == 3
