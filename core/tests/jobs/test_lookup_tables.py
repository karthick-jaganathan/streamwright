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

"""The files lookup (a connection's listing as rows) and the sql lookup (a query over other lookups' rows)."""

import datetime
import logging
import os
import sqlite3
import subprocess
import sys

import duckdb
import pytest

from streamwright.core.jobs.duckdb.engine import run_job
from streamwright.core.jobs.duckdb.plugin import JOB_ENGINE
from streamwright.core.jobs.lookups import LookupFailedError, Lookups
from streamwright.core.jobs.lookups.passes import run_passes
from streamwright.core.jobs.lookups.rules import check_lookup_warnings, check_lookups
from streamwright.core.jobs.lookups.tables import query_tables, table_rows
from streamwright.core.runtime.logs.context import current_context


def _write(path, text, age_days=0):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    if age_days:
        then = (datetime.datetime.now() - datetime.timedelta(days=age_days)).timestamp()
        os.utime(path, (then, then))
    return path


@pytest.fixture
def nas(tmp_path):
    root = tmp_path / "nas"
    _write(root / "a1" / "conv" / "f1.csv", "gclid,value\ng1,10\n")
    _write(root / "a1" / "conv" / "f2.csv", "gclid,value\ng2,20\ng3,30\n")
    _write(root / "a1" / "conv" / "old.csv", "gclid,value\ng0,1\n", age_days=60)
    _write(root / "a1" / "conv" / "it's.csv", "gclid,value\n")                  # a name SQL text cannot take
    _write(root / "a2" / "conv" / "f3.csv", "gclid,value\ng4,40\n")
    _write(root / "a3" / "elsewhere.csv", "gclid,value\n")
    with sqlite3.connect(str(tmp_path / "app.db")) as con:
        con.execute("CREATE TABLE accounts (account_id TEXT, customer_id TEXT)")
        con.executemany("INSERT INTO accounts VALUES (?, ?)", [("a1", "c1"), ("a2", "c2"), ("a3", "c3")])
        con.execute("CREATE TABLE processed (path TEXT, size INTEGER)")
    return tmp_path


def _job(tmp, **lookups):
    return {
        "kind": "DuckDBJob", "name": "feeds",
        "spec": {"lookups": {
            "accounts": {"type": "database", "connection": "app", "rows": "many",
                         "query": "SELECT account_id, customer_id FROM accounts ORDER BY account_id"},
            "feeds": {"type": "files", "connection": "nas", "for_each": "accounts",
                      "path": "{{ row.account_id }}/conv/*.csv", "path_pattern": r"/(?P<feed>[^/]+)\.csv$",
                      "modified_after": "30d"},
            "processed": {"type": "database", "connection": "app", "rows": "many",
                          "query": "SELECT path, size FROM processed"},
            "work": {"type": "sql", "rows": "many", "tables": ["feeds", "processed"],
                     "query": "SELECT f.* FROM feeds f ANTI JOIN processed p ON p.path = f.path AND p.size = f.size "
                              "ORDER BY f.path",
                     "log": {"sql": "SELECT f.path FROM feeds f SEMI JOIN processed p ON p.path = f.path",
                             "message": "feed {path} skipped: already processed"}},
            **lookups}},
        "connections": {"app": {"provider": "sqlite", "path": str(tmp / "app.db")},
                        "nas": {"provider": "files", "roots": [str(tmp / "nas")]},
                        "wh": {"provider": "duckdb", "path": str(tmp / "wh.duckdb")}},
        "steps": [{"name": "s", "sql": "SELECT 1 AS x"}],
        "outputs": [{"name": "o", "connection": "wh", "step": "s", "table": "t", "mode": "overwrite"}],
    }


def test_the_file_rules_import_on_their_own():
    # a files lookup opens its connection through the runtime, which imports io: io imported first must not cycle
    done = subprocess.run([sys.executable, "-c", "import streamwright.core.io.file_rules"], capture_output=True,
                          text=True, check=False)
    assert done.returncode == 0, done.stderr


def test_a_files_lookup_lists_each_rows_folder_with_metadata_and_leaves_out_unreadable_names(nas, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.lookups")
    found = _value(_job(nas), "feeds")
    assert [(row["account_id"], row["customer_id"], row["name"], row["feed"], row["size"]) for row in found] == [
        ("a1", "c1", "f1.csv", "f1", 18), ("a1", "c1", "f2.csv", "f2", 24), ("a2", "c2", "f3.csv", "f3", 18)]
    first = found[0]
    assert first["path"] == os.path.realpath(nas / "nas" / "a1" / "conv" / "f1.csv")
    assert first["folder"] == os.path.dirname(first["path"]) and len(first["path_id"]) == 16
    assert first["modified"].tzinfo is not None and first["changed"] is not None
    assert list(first)[:8] == ["path", "name", "folder", "path_id", "size", "modified", "changed", "created"]
    assert "lookup feeds: 1 file name(s) left out" in caplog.text            # it's.csv; old.csv is too old
    assert ("lookup feeds: 3 file(s): a1/conv/*.csv 2, a2/conv/*.csv 1, a3/conv/*.csv 0 "
            "(1 older than modified_after left out)") in caplog.text


def test_a_files_lookup_s_sql_takes_params_and_its_line_tells_the_files_listed_and_the_rows_kept(nas, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.lookups")
    job = _job(nas)
    job["spec"]["config"] = {"only": {"type": "list", "items": "string", "required": False}}
    job["spec"]["lookups"]["feeds"].update(params={"only": "{{ config.only }}"}, sql=(
        "SELECT name, account_id FROM files WHERE :only IS NULL OR account_id IN :only ORDER BY name"))
    assert [row["name"] for row in Lookups(job).value("feeds")] == ["f1.csv", "f2.csv", "f3.csv"]     # none: all
    assert [row["name"] for row in Lookups(job, {"only": ["a2"]}).value("feeds")] == ["f3.csv"]
    assert ("lookup feeds: 3 file(s): a1/conv/*.csv 2, a2/conv/*.csv 1, a3/conv/*.csv 0 (1 older than "
            "modified_after left out); 1 row(s) after its sql") in caplog.text


class _Contexts(logging.Handler):
    """Each line's message and the log context it was written in."""

    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append((record.getMessage(), dict(current_context())))


def test_a_lookup_run_once_logs_as_the_run_not_as_the_item_whose_pass_needed_it_first(nas, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.lookups")
    job = _job(nas)
    job["spec"]["lookups"]["mine"] = {"type": "sql", "rows": "many", "tables": ["feeds", "account"],
                                      "query": "SELECT f.name FROM feeds f JOIN account a USING (account_id)"}
    job["runtime"] = {"fan_out": {"over": "accounts", "as": "account", "key": "account_id",
                                  "fan_out": {"over": "mine", "as": "feed", "key": "name", "on_empty": "skip"}}}
    contexts, logger = _Contexts(), logging.getLogger("streamwright.lookups")
    logger.addHandler(contexts)
    try:
        run_passes(Lookups(job), lambda *_: (0, None))     # feeds runs once, for a1's pass or a2's: whichever is first
    finally:
        logger.removeHandler(contexts)
    listed = [context for message, context in contexts.lines if message.startswith("lookup feeds: 3 file(s)")]
    assert len(listed) == 1 and listed[0]["lookup"] == "feeds" and "item" not in listed[0]
    assert {context.get("item") for message, context in contexts.lines if ": starting (" in message} >= {"account=a1"}


def _value(job, name):
    return Lookups(job).value(name)


def test_date_windows_list_only_their_folders_and_say_which_day_matched(tmp_path):
    today = datetime.datetime.now(datetime.UTC).date()
    for back in range(4):
        day = today - datetime.timedelta(days=back)
        _write(tmp_path / "feeds" / day.strftime("%Y%m%d") / ("conv_1001_%s.csv" % day.strftime("%Y%m%d")), "x\n")
    job = {"kind": "DuckDBJob", "name": "w", "connections": {"feeds": {"provider": "files",
                                                                        "roots": [str(tmp_path / "feeds")]}},
           "spec": {"lookups": {"feeds": {"type": "files", "connection": "feeds", "path": "{day:%Y%m%d}/*",
                                          "days": {"last": 2}, "path_pattern": r"conv_(?P<account_id>\d+)_"}}}}
    found = _value(job, "feeds")
    assert [(row["day"], row["account_id"]) for row in found] == [
        (today - datetime.timedelta(days=1), "1001"), (today, "1001")]
    job["spec"]["lookups"]["feeds"]["max_files"] = 1
    with pytest.raises(LookupFailedError, match=r"lists more than 1 files \(max_files\)"):
        _value(job, "feeds")


def test_a_sql_lookup_joins_lookups_in_a_sandbox_keeps_empty_tables_typed_and_logs(nas, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.lookups")
    job = _job(nas)
    assert [row["feed"] for row in _value(job, "work")] == ["f1", "f2", "f3"]      # processed is empty: day 1
    with sqlite3.connect(str(nas / "app.db")) as con:
        con.execute("INSERT INTO processed VALUES (?, 18)", (os.path.realpath(nas / "nas" / "a1" / "conv" / "f1.csv"),))
    assert [row["feed"] for row in _value(job, "work")] == ["f2", "f3"]
    assert "lookup work: feed %s skipped: already processed" % os.path.realpath(
        nas / "nas" / "a1" / "conv" / "f1.csv") in caplog.text
    job["spec"]["lookups"]["work"]["query"] = "SELECT * FROM read_csv('%s')" % (nas / "nas" / "a2" / "conv" / "f3.csv")
    with pytest.raises(LookupFailedError, match="lookup 'work': Permission Error"):
        _value(job, "work")                                                       # no files, no network


def test_a_sql_lookup_error_quotes_no_row_value_when_row_values_are_not_shown():
    tables = {"people": table_rows("people", [{"email": "alice@example.com"}])}
    sql = "SELECT CAST(email AS INTEGER) FROM people"
    with pytest.raises(LookupFailedError) as shown:
        query_tables("who", tables, sql, redact=lambda text: text.replace("alice", "***"))
    assert "***@example.com" in str(shown.value) and "alice" not in str(shown.value)
    with pytest.raises(LookupFailedError) as hidden:
        query_tables("who", tables, sql, row_values=False)
    assert str(hidden.value) == "lookup 'who': ConversionException (row values are not shown)"


def test_validate_checks_listings_and_sql_tables(nas):
    job = _job(nas)
    assert check_lookups(job) == [] and check_lookup_warnings(job) == []
    lookups = job["spec"]["lookups"]
    lookups["feeds"].update(for_each="processed_x", path_pattern="(?P<size>x)(", modified_after="soon")
    lookups["work"]["tables"] = ["feeds", "nope"]
    lookups["single"] = {"type": "files", "connection": "nas", "path": "{{ row.id }}/*.csv", "params": {"x": "1"}}
    found = {".".join(map(str, path)): text for path, text in check_lookups(job)}
    assert "not another rows: many or files lookup" in found["lookups.feeds.for_each"]
    assert "not a regular expression" in found["lookups.feeds.path_pattern"]
    assert "neither a duration" in found["lookups.feeds.modified_after"]
    assert "'nope' is not another lookup" in found["lookups.work.tables"]
    assert "{{ row.* }} needs for_each" in found["lookups.single.path"]
    assert "the lookup has no sql" in found["lookups.single.params"]
    assert [path for path, _ in check_lookup_warnings(job)] == [("lookups", "single", "path")]
    lookups["feeds"].update(for_each="accounts", path_pattern="(?P<size>x)", modified_after="30d")
    assert "group(s) size name a listing column" in {
        ".".join(map(str, p)): t for p, t in check_lookups(job)}["lookups.feeds.path_pattern"]


def test_a_job_fans_out_over_new_feeds_one_pass_and_scope_each(nas):
    job = _job(nas)
    job["spec"]["config"] = {
        "feed_path": {"type": "string", "lookup": {"from": "feed", "field": "path"}},
        "feed_id": {"type": "string", "lookup": {"from": "feed", "field": "path_id"}},
        "feed_modified": {"type": "string", "lookup": {"from": "feed", "field": "modified"}},
        "account_id": {"type": "string", "lookup": {"from": "feed", "field": "account_id"}}}
    job["steps"] = [{"name": "rows", "connection": "nas", "read": "csv", "path": "{{ config.feed_path }}"},
                    {"name": "s", "sql": "SELECT '{{ config.account_id }}' AS account, gclid, '{{ config.feed_id }}' "
                                         "AS feed FROM rows"}]
    job["outputs"] = [{"name": "o", "connection": "wh", "step": "s", "table": "t", "mode": "append"}]
    job["runtime"] = {"fan_out": {"over": "work", "as": "feed", "concurrency": 2, "on_empty": "skip"},
                      "state": {"sqlite": str(nas / "state.db"), "apply_migrations": True,
                                "scope": "account:{{ config.account_id }}:feed:{{ config.feed_id }}",
                                "job_key": "{{ config.feed_modified }}"}}
    report = JOB_ENGINE.validate_job(job)
    assert report.valid, [str(issue) for issue in report.issues]
    result = run_job(job)
    assert result.exit_code == 0, result.error
    assert len(result.passes) == 3 and {p["status"] for p in result.passes} == {"ok"}
    with duckdb.connect(str(nas / "wh.duckdb")) as con:
        assert con.execute("SELECT account, gclid FROM t ORDER BY gclid").fetchall() == [
            ("a1", "g1"), ("a1", "g2"), ("a1", "g3"), ("a2", "g4")]
    assert run_job(job).exit_code == 0                                  # the job keys: nothing runs twice
    with duckdb.connect(str(nas / "wh.duckdb")) as con:
        assert con.execute("SELECT count(*) FROM t").fetchone()[0] == 4
