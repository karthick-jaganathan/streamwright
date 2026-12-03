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


"""Macros: the .sql files of CREATE MACRO statements a source or a DuckDBJob lists under `macros:`."""

import logging
import os
import re
from decimal import Decimal

import pytest

from streamwright.core.config.loader import read_source
from streamwright.core.engine.runner import SourceError, SourceRunner
from streamwright.core.engine.sql import Sandbox
from streamwright.core.jobs.duckdb import run_job, validate_job, validate_job_text
from streamwright.core.sdk.testing import MemoryOutput
from streamwright.core.sql.macros import check_macros
from streamwright.core.validation.engine import check_components, validate_source, validate_text

CODES = """\
-- our status code: an unknown status fails the step
CREATE MACRO status_code(status) AS coalesce(
  MAP {'ENABLED': 'live', 'PAUSED': 'paused', 'REMOVED': 'ended'}[status],
  CASE WHEN status IS NOT NULL THEN error(format('status_code: no code for {}', status)) END);

CREATE MACRO from_micros(v) AS round(v::BIGINT * 0.000001, 2);
"""
STREAM = """\
requests:
  - name: raw
    operation: {path: /campaigns, records: {path: data}}
transform:
  mode: page
  steps:
    - name: campaigns
      select: SELECT record->>'id' AS id, status_code(record->>'status') AS status, from_micros(record->>'cost') AS cost
        FROM raw
export:
  campaigns: {step: campaigns, primary_key: [id]}
"""
JOB = """\
kind: DuckDBJob
name: standard_campaigns
macros: [../shared/codes.sql]
connections:
  out: {provider: files, roots: [../out]}
steps:
  - name: campaigns
    sql: SELECT * FROM (VALUES ('c1', 'ENABLED', 1234567), ('c2', 'REMOVED', NULL)) t(id, status, cost_micros)
  - name: standard
    sql: SELECT id, status_code(status) AS status, from_micros(cost_micros) AS cost FROM campaigns
outputs:
  - {name: standard_file, connection: out, step: standard, mode: overwrite, path: standard.tsv, format: tsv}
"""


def _write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _source(tmp_path, base_url, stream=STREAM):
    """A source folder whose source.yaml lists ../shared/codes.sql."""
    _write(tmp_path / "shared" / "codes.sql", CODES)
    _write(tmp_path / "demo" / "source.yaml", "kind: source\nname: demo\nspec: {secrets: {token: {type: string}}}\n"
           "auth: {type: bearer, token: \"{{ secrets.token }}\"}\nhttp: {base_url: \"%s\"}\n"
           "macros: [../shared/codes.sql]\n" % base_url)
    _write(tmp_path / "demo" / "streams" / "campaigns.yaml", stream)
    return tmp_path / "demo"


def test_each_problem_of_the_files_is_told_with_its_line(tmp_path):
    _write(tmp_path / "bad.sql", "CREATE MACRO t(x) AS TABLE SELECT x;\n"
                                 "CREATE TABLE z AS SELECT 1;\n"
                                 "CREATE MACRO lower(x) AS x;\n"
                                 "CREATE MACRO leak() AS current_setting('threads');\n"
                                 "CREATE MACRO peek() AS (SELECT count(*) FROM duckdb_tables());\n"
                                 "CREATE MACRO later(x) AS ok(x);\n"
                                 "CREATE MACRO ok(x) AS x;\n"
                                 "/* again */ CREATE OR REPLACE MACRO ok(x) AS x;\n")
    _write(tmp_path / "broken.sql", "CREATE MACRO fine(x) AS x;\nCREATE MACRO b(x AS ;\n")
    macros, problems = check_macros(["bad.sql", "missing.sql", "broken.sql"], str(tmp_path))
    assert not macros
    # (DuckDB's "Did you mean" hint is left out: it changes between versions)
    assert [(problem.file.rsplit("/", 1)[-1], problem.line, re.sub(r' Did you mean "[^"]*"\?', "", problem.message))
            for problem in problems] == [
        ("missing.sql", None, "cannot read it: No such file or directory"),
        ("bad.sql", 1, "macro t is a table macro (AS TABLE): only scalar macros, one expression"),
        ("bad.sql", 2, "only CREATE MACRO statements (write each as CREATE MACRO name(parameters) AS expression), "
                       "not: CREATE TABLE z AS SELECT 1"),
        ("bad.sql", 3, "macro lower would replace DuckDB's function lower: rename it"),
        # the sandbox's steps may not call it, and its checks cannot see inside a macro a step calls
        ("bad.sql", 4, "macro leak calls current_setting, which SQL here may not call"),
        ("bad.sql", 5, "macro peek calls the table function(s) duckdb_tables: a macro is one expression over its "
                       "parameters"),
        ("bad.sql", 6, "macro later: Catalog Error: Scalar Function with name ok does not exist! (a macro calls "
                       "built-in functions and the macros made before it)"),
        ("bad.sql", 8, "macro ok is defined twice (first at %s:7)" % (tmp_path / "bad.sql")),
        ("broken.sql", 2, "Parser Error: syntax error at or near \"AS\"")]
    _, problems = check_macros(["codes.sql"])
    assert [problem.message for problem in problems] == [
        "a relative path starts at the manifest's folder, and this manifest was not read from a file: use an "
        "absolute path"]


def test_a_source_s_steps_call_its_macros_and_an_unknown_code_fails_its_stream(tmp_path, api, caplog):
    source = read_source(str(_source(tmp_path, api.url)))
    assert source["macros"] == [str(tmp_path / "shared" / "codes.sql")]   # relative to the source's folder
    api.routes[("GET", "/campaigns")] = lambda request: (200, {"data": [{"id": "c1", "status": "PAUSED",
                                                                         "cost": "1234567"}]})
    output = MemoryOutput()
    with caplog.at_level(logging.INFO, logger="streamwright.source"):
        SourceRunner(source, {}, {"token": "t"}, output=output).run()
    assert [record for _, record in output.records] == [{"id": "c1", "status": "paused", "cost": Decimal("1.23")}]
    assert "macros status_code, from_micros from %s (sha256 " % (tmp_path / "shared" / "codes.sql") in caplog.text
    api.routes[("GET", "/campaigns")] = lambda request: (200, {"data": [{"id": "c2", "status": "IN_PROCESS"}]})
    with pytest.raises(SourceError, match="status_code: no code for IN_PROCESS"):
        SourceRunner(source, {}, {"token": "t"}, output=MemoryOutput()).run()


def test_validate_compiles_a_source_s_steps_with_its_macros(tmp_path):
    folder = _source(tmp_path, "https://api.example.com")
    assert validate_source(str(folder), source_check=check_components) == []
    _write(folder / "streams" / "campaigns.yaml", STREAM.replace("from_micros(", "from_micro("))
    issues = validate_source(str(folder), source_check=check_components)
    assert [(issue.code, issue.message.split("!")[0]) for issue in issues] == [
        ("sql-check", "Catalog Error: Scalar Function with name from_micro does not exist")]
    _write(tmp_path / "shared" / "codes.sql", CODES + "CREATE MACRO lower(x) AS x;\n")
    issues = validate_source(str(folder), source_check=check_components)
    assert [(issue.code, issue.file, issue.line) for issue in issues] == [
        ("bad-macro", str(tmp_path / "shared" / "codes.sql"), 7)]
    # a source given as text has no folder: its macro files are not read, nor its steps compiled
    text = (folder / "source.yaml").read_text().replace("macros:", "streams:\n  - name: campaigns\n%s\nmacros:" % (
        "\n".join("    " + line for line in STREAM.splitlines())))
    assert [(issue.code, issue.path) for issue in validate_text(text, source_check=check_components)] == [
        ("files-not-read", "macros")]


def test_a_job_s_sql_calls_its_macros(tmp_path):
    _write(tmp_path / "shared" / "codes.sql", CODES)
    job = _write(tmp_path / "jobs" / "standard.yaml", JOB)
    assert validate_job(str(job)).issues == []
    assert run_job(str(job)).exit_code == 0
    assert (tmp_path / "out" / "standard.tsv").read_text() == "id\tstatus\tcost\nc1\tlive\t1.23\nc2\tended\t\n"
    _write(tmp_path / "shared" / "codes.sql", CODES + "CREATE MACRO round(x) AS x;\n")
    assert [(issue.code, issue.line, issue.message) for issue in validate_job(str(job)).issues] == [
        ("bad-macro", 7, "macro round would replace DuckDB's function round: rename it")]
    assert [(issue.code, issue.path) for issue in validate_job_text(JOB).issues] == [("files-not-read", "macros")]


def test_a_default_is_a_literal_and_a_macro_file_is_a_small_regular_file(tmp_path):
    (tmp_path / "proxy.sql").write_text("CREATE MACRO proxy_url(x, p := current_setting('http_proxy')) AS p;\n")
    (tmp_path / "plus.sql").write_text("CREATE MACRO plus(a, b := 5, c := 'x := y', d := -1.5, e := NULL) AS a + b;\n")
    os.mkfifo(tmp_path / "fifo.sql")
    (tmp_path / "big.sql").write_text("-- a comment line\n" * 70000)
    assert [str(problem.message) for problem in check_macros(["proxy.sql"], str(tmp_path))[1]] == [
        "macro proxy_url: a parameter's default is a number, text, true, false or null, not current_setting ( "
        "'http_proxy' )"]
    assert check_macros(["plus.sql"], str(tmp_path))[1] == []
    assert [problem.message for problem in check_macros(["fifo.sql", "big.sql"], str(tmp_path))[1]] == [
        "cannot read it: not a file", "larger than 1048576 bytes: a macro file is a few statements"]


def test_sql_never_reads_the_proxy_credentials_of_the_environment(monkeypatch):
    monkeypatch.setenv("HTTP_PROXY", "http://user:pw@proxy.example:3128")
    sandbox = Sandbox()
    try:
        assert sandbox._quiet.execute("SELECT current_setting('http_proxy')").fetchone() == ("",)
    finally:
        sandbox.close()
