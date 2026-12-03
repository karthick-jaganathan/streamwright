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
"""Run logs (--log-dir): a run's own file of JSON lines, its cap, its gzip blocks, retention and its sw_run_logs row."""

import datetime
import glob
import gzip
import json
import logging
import os
import pathlib
import re
import shlex
import sys
import threading

import pytest

from streamwright.core import cli
from streamwright.core.jobs.duckdb.engine import run_job
from streamwright.core.jobs.run_logs import RunLog, command_text, run_command
from streamwright.core.jobs.state import SqlStateStore
from streamwright.core.jobs.state.url import open_url
from streamwright.core.runtime.logs import run_file
from streamwright.core.runtime.logs.context import log_context
from streamwright.core.runtime.logs.run_file import (
    RunLogFile,
    RunLogSettings,
    day_folder,
    file_name,
    prune_days,
    safe_run_id,
)
from streamwright.core.runtime.logs.run_log_read import LogPathError, RunLogReader, resolve
from streamwright.core.runtime.redact import Redactor

LOG = logging.getLogger("streamwright.duckdb")
JOB_YAML = ("kind: DuckDBJob\nname: demo.run_logs\nconnections: {wh: {provider: duckdb, path: ':memory:'}}\n"
            "steps: [{name: s, sql: 'SELECT 1 AS n'}]\n"
            "outputs: [{name: o, connection: wh, step: s, table: t, mode: overwrite}]\n"
            "runtime: {state: {sqlite: %s}}\n")


@pytest.fixture(autouse=True)
def _info():
    """streamwright's INFO lines reach the handlers, as under a command's LogSetup."""
    logger = logging.getLogger("streamwright")
    level = logger.level
    logger.setLevel(logging.INFO)
    yield
    logger.setLevel(level)


def _lines(path):
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        return [json.loads(line) for line in stream]


def _file(settings, entry):
    """The file of a run's log entry: its path, as the host that wrote it names it."""
    assert entry["path"].startswith(settings.directory + os.sep)
    return entry["path"]


def _job(tmp_path, **extra):
    return {"kind": "DuckDBJob", "name": "demo.run_logs",
            "connections": {"wh": {"provider": "duckdb", "path": ":memory:"}},
            "steps": [{"name": "s", "sql": "SELECT 1 AS n"}],
            "outputs": [{"name": "o", "connection": "wh", "step": "s", "table": "t", "mode": "overwrite"}],
            "runtime": {"state": {"sqlite": str(tmp_path / "state.db")}}, **extra}


def test_a_runs_file_is_named_by_its_job_run_and_start_in_utc_day_folders(tmp_path):
    later = datetime.datetime(2026, 12, 1, 23, 30, tzinfo=datetime.timezone(datetime.timedelta(hours=-5)))
    assert file_name("google_ads.feeds", "sw_abc", later) == "google_ads.feeds.sw_abc.20261202T043000Z.log"
    assert day_folder(later) == "2026/12/02"
    hashed = safe_run_id("caller.id/../x")                       # serve's X-Request-ID may hold dots
    assert hashed.startswith("h") and len(hashed) == 21 and safe_run_id("sw_Ab-1_") == "sw_Ab-1_"
    assert RunLogSettings.from_environ({}) is None
    found = RunLogSettings.from_environ({"STREAMWRIGHT_LOG_DIR": str(tmp_path)})
    assert (found.directory, found.max_bytes, found.retention) == (str(tmp_path), 100 << 20,
                                                                   datetime.timedelta(days=30))
    assert RunLogSettings.from_environ({}, directory=str(tmp_path), retention=datetime.timedelta(0)).retention is None


def test_a_runs_file_holds_only_its_lines_as_json_redacted_and_cut(tmp_path):
    settings = RunLogSettings(str(tmp_path))
    one = RunLogFile(settings, "feeds", "sw_one", redact=Redactor(["s3cret"]), max_chars=60).open()
    two = RunLogFile(settings, "feeds", "sw_two").open()

    def run(run_id, count):                                       # runs side by side in one process
        with log_context(request_id=run_id, job="feeds", job_id="feeds-00000001"):
            for number in range(count):
                LOG.info("%s line %d with s3cret", run_id, number)

    threads = [threading.Thread(target=run, args=("sw_one", 50)), threading.Thread(target=run, args=("sw_two", 30))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    with log_context(request_id="sw_one"):
        LOG.warning("x" * 100)
        LOG.error("failed")
    LOG.info("no run's line")
    first, second = one.close(), two.close()
    lines = _lines(_file(settings, first))
    assert len(lines) == first["line_count"] == 52
    assert (first["error_count"], first["warning_count"], first["status"]) == (1, 1, "complete")
    assert {line["request_id"] for line in lines} == {"sw_one"} and first["path"].endswith(".log.gz")
    assert (lines[0]["job_id"], lines[0]["level"], lines[0]["logger"]) == ("feeds-00000001", "INFO",
                                                                           "streamwright.duckdb")
    assert not any("s3cret" in line["message"] for line in lines)
    assert lines[50]["message"] == "x" * 60 + "... [truncated 40 chars]"
    assert len(_lines(_file(settings, second))) == second["line_count"] == 30
    assert oct(os.stat(_file(settings, first)).st_mode & 0o777) == "0o640"


def test_past_its_cap_a_file_keeps_its_first_tenth_and_last_lines_in_blocks_read_alone(tmp_path, monkeypatch):
    monkeypatch.setattr(run_file, "BLOCK_BYTES", 2000)
    settings = RunLogSettings(str(tmp_path), max_bytes=20_000)
    found = RunLogFile(settings, "feeds", "sw_big").open()
    with log_context(request_id="sw_big"):
        for number in range(1000):
            LOG.info("line %04d %s", number, "y" * 40)
    folder, name = os.path.dirname(found.base), os.path.basename(found.base)
    assert len(os.listdir(folder)) == 10                          # the first tenth and nine segments
    entry = found.close()
    with open(_file(settings, entry), "rb") as stream:
        data = stream.read()
    text = gzip.decompress(data).decode().splitlines()
    assert (entry["status"], entry["line_count"], entry["stored_bytes"]) == ("cut", len(text), len(data))
    assert entry["bytes"] > 100_000 and len(entry["blocks"]) > 3
    assert [json.loads(line)["message"][:9] for line in (text[0], text[-1])] == ["line 0000", "line 0999"]
    assert sum("were dropped here" in line for line in text) == 1
    ends = [offset for offset, _ in entry["blocks"][1:]] + [len(data)]
    for (offset, first), end in zip(entry["blocks"], ends, strict=True):
        assert gzip.decompress(data[offset:end]).decode().splitlines()[0] == text[first]
    assert os.listdir(folder) == [name + ".gz"]


def test_retention_deletes_the_day_folders_that_ended_before_it_and_nothing_else(tmp_path):
    for folder in ("2026/10/31", "2026/11/01", "2026/12/01", "2025/01/05", "notes"):
        os.makedirs(tmp_path / folder)
    (tmp_path / "2026" / "10" / "31" / "a.log.gz").write_text("x")
    now = datetime.datetime(2026, 12, 1, 12, tzinfo=datetime.UTC)
    assert prune_days(str(tmp_path), None, now) == 0
    assert prune_days(str(tmp_path), datetime.timedelta(days=30), now) == 2
    assert sorted(os.listdir(tmp_path)) == ["2026", "notes"] and sorted(os.listdir(tmp_path / "2026")) == ["11", "12"]


def test_a_file_that_cannot_be_written_stops_says_why_once_and_the_run_goes_on(tmp_path, capsys, monkeypatch):
    blocked = tmp_path / "logs"
    blocked.write_text("a file, not a folder")
    found = RunLogFile(RunLogSettings(str(blocked)), "feeds", "sw_x").open()
    with log_context(request_id="sw_x"):
        LOG.info("the run goes on")
    assert found.entry()["status"] == "failed" and found.close()["status"] == "failed"
    assert capsys.readouterr().err.count("stopped") == 1
    writing = RunLogFile(RunLogSettings(str(tmp_path / "full")), "feeds", "sw_y").open()

    def full(fd, data):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(run_file, "_write_all", full)
    with log_context(request_id="sw_y"):
        LOG.info("one")
        LOG.info("two")
    entry = writing.close()
    assert (entry["status"], entry["line_count"]) == ("failed", 0) and capsys.readouterr().err.count("stopped") == 1


def test_a_run_log_is_recorded_once_when_its_store_opens_and_once_when_it_ends(tmp_path, caplog):
    store = open_url("sqlite:///%s" % (tmp_path / "state.db"))
    store.prepare(migrate=True)
    settings = RunLogSettings(str(tmp_path / "logs"))
    log = RunLog.start(settings, "feeds", "sw_r")
    log.opened(store)
    log.opened(store)
    assert store.get_run_log("feeds", "sw_r")["status"] == "writing"
    entry = log.close(store)
    assert log.close(store) is entry and store.get_run_log("feeds", "sw_r")["path"] == entry["path"]
    memory = RunLog.start(settings, "feeds", "sw_m", persistent=False)  # an in-memory store keeps no history
    memory.opened(store)
    memory.close(store)
    assert store.get_run_log("feeds", "sw_m") is None and RunLog.start(None, "feeds", "sw_n") is None

    class Missing:
        def record_run_log(self, job_name, run_id, found):
            raise RuntimeError("no such table: sw_run_logs\nmore")

    missing = RunLog.start(settings, "feeds", "sw_b")
    missing.opened(Missing())
    missing.close(Missing())
    assert [record.message for record in caplog.records if record.name == "streamwright.jobs.run_log"
            and record.levelno == logging.WARNING][-2:] == [
        "where the run's log is was not recorded in its state store: no such table: sw_run_logs"] * 2


def test_a_job_run_writes_its_file_and_records_it_when_its_store_opens_and_when_it_ends(tmp_path, monkeypatch):
    statuses, record = [], SqlStateStore.record_run_log

    def recording(self, job_name, run_id, found):
        statuses.append(found["status"])
        return record(self, job_name, run_id, found)

    monkeypatch.setattr(SqlStateStore, "record_run_log", recording)
    settings = RunLogSettings(str(tmp_path / "logs"))
    assert run_job(_job(tmp_path), run_logs=settings, apply_state_migrations=True).exit_code == 0
    assert statuses == ["writing", "complete"]
    store = open_url("sqlite:///%s" % (tmp_path / "state.db"))
    run = store.list_runs("demo.run_logs")[0]
    found = store.get_run_log("demo.run_logs", run["run_id"])
    lines = _lines(_file(settings, found))
    assert found["line_count"] == len(lines) and {line["request_id"] for line in lines} == {run["run_id"]}
    messages = [line["message"] for line in lines]
    assert messages[0].startswith("Starting at ") and messages[1] == "Process PID is %d" % os.getpid()
    assert messages[2].startswith("the run's log: ") and any(line.get("event") == "completed" for line in lines)
    assert messages[-4:-2] == ["Exit code 0", "Succeeded."]       # no command holds it: the run says how it ended
    files = glob.glob(os.path.join(settings.directory, "*", "*", "*", "*"))
    assert run_job(_job(tmp_path), run_logs=settings, dry_run=True).exit_code == 0      # a dry run: no file
    monkeypatch.setenv("STREAMWRIGHT_LOG_DIR", str(tmp_path / "env"))
    assert run_job(_job(tmp_path), run_logs=False).exit_code == 0                        # none, whatever the env
    assert glob.glob(os.path.join(settings.directory, "*", "*", "*", "*")) == files
    assert not os.path.exists(tmp_path / "env")
    assert run_job(_job(tmp_path)).exit_code == 0                                        # the env's
    assert len(glob.glob(str(tmp_path / "env" / "*" / "*" / "*" / "*.log.gz"))) == 1


def test_run_takes_the_log_options_and_state_runs_shows_where_the_log_is(tmp_path, capsys):
    job, url = tmp_path / "job.yaml", "sqlite:///%s" % (tmp_path / "state.db")
    job.write_text(JOB_YAML % (tmp_path / "state.db"))
    assert cli.main(["run", str(job), "--log-dir", str(tmp_path / "logs"), "--log-max-size", "5MB",
                     "--log-retention", "7", "--apply-state-migrations"]) == 0
    assert len(glob.glob(str(tmp_path / "logs" / "*" / "*" / "*" / "demo.run_logs.*.log.gz"))) == 1
    store = open_url(url)
    run_id = store.list_runs()[0]["run_id"]
    capsys.readouterr()
    assert cli.main(["state", "runs", "--url", url, "--run-id", run_id]) == 0
    shown = json.loads(capsys.readouterr().out)
    assert shown["status"] == "succeeded" and shown["log"]["status"] == "complete" and "blocks" not in shown["log"]
    store.record_run_log("demo.run_logs", "sw_died", {"path": "2026/12/01/x.log", "status": "writing",
                                                      "started_at": datetime.datetime.now(datetime.UTC)})
    assert cli.main(["state", "runs", "--url", url, "--run-id", "sw_died"]) == 0
    out = capsys.readouterr()
    assert json.loads(out.out)["job_name"] == "demo.run_logs" and "it is running, or it died" in out.err
    with pytest.raises(SystemExit):
        cli.main(["run", str(job), "--log-max-size", "10KB"])
    assert "at least 1MB (0: no cap)" in capsys.readouterr().err


def test_a_commands_run_log_names_the_command_holds_its_recap_and_ends_with_its_exit_code(tmp_path, monkeypatch):
    job, url = tmp_path / "job.yaml", "sqlite:///%s" % (tmp_path / "state.db")
    job.write_text(JOB_YAML % (tmp_path / "state.db"))
    argv = ["run", str(job), "--log-dir", str(tmp_path / "logs"), "--apply-state-migrations"]
    monkeypatch.setattr(sys, "argv", ["/opt/streamwright/bin/sw", *argv])
    assert cli.main(argv) == 0
    store = open_url(url)
    run = store.list_runs()[0]
    messages = [line["message"] for line in _lines(store.get_run_log("demo.run_logs", run["run_id"])["path"])]
    assert messages[0].startswith("Starting at ") and messages[1] == "Process PID is %d" % os.getpid()
    assert messages[2] == "Running command sw " + shlex.join(argv) and messages[3].startswith("the run's log: ")
    assert messages[-5].startswith("job demo.run_logs finished: 1 batch(es)")            # the command's recap
    assert messages[-4:-2] == ["Exit code 0", "Succeeded."] and messages[-2].startswith("Finished at ")
    assert re.fullmatch(r"Execution time was \d+ seconds \(00:00:\d\d:\d\d\)", messages[-1])


def test_a_job_that_is_not_valid_is_a_failed_run_whose_log_says_why(tmp_path, capsys):
    job, url = tmp_path / "job.yaml", "sqlite:///%s" % (tmp_path / "state.db")
    written, logs = JOB_YAML % (tmp_path / "state.db"), ["--log-dir", str(tmp_path / "logs")]
    job.write_text(written.replace("step: s,", "step: nope,"))
    assert cli.main(["run", str(job), *logs]) == 1             # no state database yet: no history to add to, no word
    assert not os.path.exists(tmp_path / "state.db") and "run history" not in capsys.readouterr().err
    job.write_text(written)
    assert cli.main(["run", str(job), "--apply-state-migrations", *logs]) == 0
    job.write_text(written.replace("step: s,", "step: nope,"))
    assert cli.main(["run", str(job), *logs]) == 1
    store = open_url(url)
    found = store.list_runs()[0]
    run, log = store.get_run("demo.run_logs", found["run_id"]), store.get_run_log("demo.run_logs", found["run_id"])
    assert (run["status"], run["unbatched_failures"]) == ("failed", 1)
    assert run["error_message"].startswith("JobInvalidError: the job has problems:") and "nope" in run["error_message"]
    lines = _lines(log["path"])
    assert (log["status"], log["error_count"]) == ("complete", 1) and log["line_count"] == len(lines)
    assert [line["event"] for line in lines if line["level"] == "ERROR"] == ["job_invalid"]
    assert [line["message"] for line in lines][-4:-2] == ["Exit code 1", "Failed."]


def test_a_command_ends_its_runs_log_with_its_exit_code_also_when_it_is_interrupted(tmp_path):
    with pytest.raises(KeyboardInterrupt), run_command(["/usr/bin/sw", "run", "x.yaml"], job="feeds") as command:
        log = RunLog.start(RunLogSettings(str(tmp_path / "logs")), "feeds", command.request_id)
        assert log.close() is None                                # the command ends it, after its own lines
        LOG.error("the command's own line")
        raise KeyboardInterrupt
    messages = [line["message"] for line in _lines(log.file.path)]
    assert messages[2] == "Running command sw run x.yaml" and "the command's own line" in messages
    assert messages[-4:-2] == ["Exit code 130", "Interrupted."]


def test_a_command_line_is_shown_as_a_shell_takes_it_with_credentials_masked():
    assert command_text(["/opt/bin/sw", "run", "job.yaml", "--set", "api_key=s3cret", "--set=client_secret=x",
                         "--set", "client=acme corp", "--log", "streamwright.http=DEBUG", "--url",
                         "postgresql://sw:pw@db/sw"]) == (
        "sw run job.yaml --set 'api_key=***' '--set=client_secret=***' --set 'client=acme corp' "
        "--log streamwright.http=DEBUG --url postgresql://sw:***@db/sw")


def _write(settings, run_id, count, *, close=True, job="feeds"):
    found = RunLogFile(settings, job, run_id).open()
    with log_context(request_id=run_id):
        for number in range(count):
            with log_context(job_id="feeds-%08d" % (number % 3)):
                (LOG.error if number % 10 == 0 else LOG.info)("line %04d", number)
    return found, (found.close() if close else found.entry())


def test_a_runs_path_is_read_only_inside_the_log_directory_and_only_as_its_own(tmp_path):
    entry = {"path": "/var/log/streamwright/2026/12/01/feeds.sw_a.20261201T093000Z.log.gz"}   # the writer's host's
    expected = os.path.join(os.path.realpath(tmp_path), "2026", "12", "01", "feeds.sw_a.20261201T093000Z.log.gz")
    assert resolve(str(tmp_path), entry, "feeds", "sw_a") == expected == resolve(
        str(tmp_path), {"path": "2026/12/01/feeds.sw_a.20261201T093000Z.log.gz"}, "feeds", "sw_a")
    for job, run_id, path in (("feeds", "sw_b", entry["path"]), ("other", "sw_a", entry["path"]),
                              ("feeds", "sw_a", "2026/12/01/../../../etc/feeds.sw_a.20261201T093000Z.log"),
                              ("feeds", "sw_a", "/etc/feeds.sw_a.20261201T093000Z.log"),
                              ("feeds", "sw_a", "2026/12/01/feeds.sw_a.20261201T093000Z.txt")):
        with pytest.raises(LogPathError):
            resolve(str(tmp_path), {"path": path}, job, run_id)
    outside = tmp_path / "outside"
    outside.mkdir()
    os.makedirs(tmp_path / "logs" / "2026" / "12")
    os.symlink(outside, tmp_path / "logs" / "2026" / "12" / "01")
    with pytest.raises(LogPathError, match="leads out"):
        resolve(str(tmp_path / "logs"), entry, "feeds", "sw_a")


def test_a_finished_log_is_read_a_page_at_a_time_both_ways_filtered_within_a_budget(tmp_path, monkeypatch):
    monkeypatch.setattr(run_file, "BLOCK_BYTES", 3000)
    settings = RunLogSettings(str(tmp_path))
    _, entry = _write(settings, "sw_f", 300)
    reader = RunLogReader(_file(settings, entry), entry["blocks"])
    assert len(entry["blocks"]) > 5 and reader.media_type == "application/gzip"
    page = reader.page(limit=50)
    assert [line["line"] for line in page["lines"]] == list(range(251, 301)) and not page["more"]
    numbers = [line["line"] for line in page["lines"]]
    while page["before"]:                                         # back to the first line, a page at a time
        page = reader.page(before=page["before"], limit=70)
        numbers = [line["line"] for line in page["lines"]] + numbers
    assert numbers == list(range(1, 301)) and page["lines"][0]["message"] == "line 0000"
    first = reader.page(after="b0.0", limit=3)
    later = reader.page(after=first["after"], limit=3)
    assert [line["line"] for line in first["lines"] + later["lines"]] == [1, 2, 3, 4, 5, 6]
    errors = reader.page(levels=("error",), limit=500)
    assert [line["message"] for line in errors["lines"]][:3] == ["line 0000", "line 0010", "line 0020"]
    assert len(errors["lines"]) == 30 and errors["before"] is None
    batch = reader.page(job_id="feeds-00000001", text="LINE 00", limit=500)
    assert {line["job_id"] for line in batch["lines"]} == {"feeds-00000001"} and len(batch["lines"]) == 33
    short = reader.page(text="no such text", scan=5000)
    assert short["lines"] == [] and short["more"] and short["before"] is not None
    stale = reader.page(before="f0.100")                          # a cursor of the file before it was compressed
    assert stale["reset"] and stale["lines"][-1]["line"] == 300
    assert b"".join(reader.chunks()) == pathlib.Path(_file(settings, entry)).read_bytes()


def test_a_log_still_written_is_read_across_its_segments_without_a_line_not_ended(tmp_path):
    settings = RunLogSettings(str(tmp_path), max_bytes=1024 * 1024)
    found, entry = _write(settings, "sw_w", 3000, close=False)
    os.write(found._writer.fd, b'{"message": "half')             # a line the run is writing
    reader = RunLogReader(_file(settings, entry))
    assert len(reader.source.numbers) > 2 and reader.media_type == "application/x-ndjson"
    page = reader.page(limit=100)
    assert [line["message"] for line in page["lines"]][-1] == "line 2999" and "line" not in page["lines"][0]
    messages = [line["message"] for line in page["lines"]]
    while page["before"]:
        page = reader.page(before=page["before"], limit=500)
        messages = [line["message"] for line in page["lines"]] + messages
    assert messages == ["line %04d" % number for number in range(3000)]
    tail = reader.page(limit=1)
    os.write(found._writer.fd, b' done", "level": "INFO"}\n')     # the line ends
    with log_context(request_id="sw_w"):
        LOG.info("new line")
    later = RunLogReader(_file(settings, entry)).page(after=tail["after"])
    assert [line["message"] for line in later["lines"]] == ["half done", "new line"]
    assert b"line 0000" in b"".join(reader.chunks())
    found.close()
