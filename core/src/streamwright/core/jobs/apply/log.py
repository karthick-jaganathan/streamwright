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
"""
An apply output's `log:` (DuckDBJob and SparkJob, one meaning): once a run has sent a batch's rows of the output, a line
per row of its results, as a step's `log:` logs a step's rows (on the `streamwright.output` logger):

    output <name>: <message, its {column} placeholders filled from the row>
    output <name>: ... and N more row(s)

The results are a table named after the output: the row's columns, as the output's SQL made them, and `outcome`, a
struct of `status` (applied or failed), `error_code`, `error_message`, `result` (JSON: what the vendor returned for an
applied row), `row` (the row's number among the output's rows of the batch, from 1) and, for a rejected row, `tag` and
`then` (its error rule's, runtime.error_rules) and `error` (JSON: the vendor error's other fields, e.g. a subcode).
`sql`, a SELECT over that table, picks and shapes the lines (e.g. the failed rows, or a count per error code); without
it, every row is logged. `log:` may be a list: each entry its own SELECT, message, level and max_rows, logged in turn
over the same results (e.g. a count per error code, then the rows). It runs in an in-memory DuckDB that holds only the
results (no files, no network). The rows logged are the ones this run sent; an entry that cannot run is a warning,
never a failure (the rows were sent), and the others still run. A run that may not log row values
(`streamwright serve`) logs only how many rows each SELECT returned.
"""

import json
import logging
import os
import tempfile

import duckdb

from streamwright.core.jobs.fields import Field
from streamwright.core.jobs.step_log import LOG_KEY, STEP_LOG_FIELD, StepLog, StepLogError, log_step_rows
from streamwright.core.runtime.apply import FAILED
from streamwright.core.runtime.logs.sql import logged
from streamwright.core.sql.quote import quote_ident

__all__ = ["OUTCOME", "OUTCOME_TYPE", "OUTPUT_LOG", "OUTPUT_LOG_FIELD", "OutputLog", "check_output_log",
           "empty_results", "log_outcomes", "output_logs", "pinned_results", "results_table"]

OUTPUT_LOG = logging.getLogger("streamwright.output")
_ENTRY = Field("object", fields={
    **STEP_LOG_FIELD.fields,
    "sql": Field("string", description="apply outputs: a SELECT over the results, the table named after the output "
                                       "(its columns, and outcome.status, outcome.error_code, outcome.error_message, "
                                       "outcome.result, outcome.row, outcome.tag, outcome.then, outcome.error); "
                                       "default: every row"),
    "message": Field("string", required=True,
                     description="the line logged per row: text with {column} placeholders of the SELECT's columns "
                                 "(or {outcome.status}, ... without sql)"),
}, description="apply outputs: log the results of the rows a run sent (streamwright.output): `output <name>: "
               "<message>` per row, up to max_rows")
OUTPUT_LOG_FIELD = Field(("object", "array"), fields=_ENTRY.fields, items=_ENTRY,
                         description=_ENTRY.description + "; or a list of them, each logged in turn (e.g. a count per "
                                                          "error code, then the rows)")
_LIMITS = ("SET threads = 1", "SET memory_limit = '256MB'")
OUTCOME = "outcome"
OUTCOME_TYPE = ('STRUCT(status VARCHAR, error_code VARCHAR, error_message VARCHAR, result JSON, "row" BIGINT, '
                'tag VARCHAR, "then" VARCHAR, error JSON)')
_LOCK = ("SET enable_external_access = false", "SET lock_configuration = true")


class OutputLog(StepLog):
    """An apply output's `log:`, parsed: its message, level, max_rows and SELECT."""

    kind, logger, event = "output", OUTPUT_LOG, "output_log"

    def __init__(self, output, spec, where=LOG_KEY):
        super().__init__(output, spec)
        self.sql, self.where = spec.get("sql"), where       # where: log, or log[i] of a list


def _entries(log):
    """[(where, entry)] of a `log:`: the mapping, or each mapping of a list (log[i])."""
    if isinstance(log, list):
        return [("%s[%d]" % (LOG_KEY, index), entry) for index, entry in enumerate(log)]
    return [(LOG_KEY, log)]


def output_logs(item):
    """The OutputLogs of an apply output (its `log:`, one or a list), in order; () without one."""
    return tuple(OutputLog(item["name"], entry, where) for where, entry in _entries(item.get(LOG_KEY))
                 if isinstance(entry, dict))


def _one_select(sql):
    """Raises StepLogError unless `sql` is one SELECT (parsed, never run)."""
    try:
        statements = duckdb.connect().extract_statements(sql)
    except duckdb.Error as exc:
        raise StepLogError("log.sql: %s" % str(exc).splitlines()[0]) from None
    if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
        raise StepLogError("log.sql: one SELECT over the results is expected")


def check_output_log(log):
    """
    Problems of an apply output's `log:` the structure check does not see: [(code, at, message, is_warning)], `at`
    the path below `log` (() or (i,) for an entry of a list).
    """
    found = []
    for index, (_, entry) in enumerate(_entries(log)):
        if not isinstance(entry, dict) or "message" not in entry:
            continue                              # the structure check reports it
        try:
            OutputLog("output", entry)
            if isinstance(entry.get("sql"), str):
                _one_select(entry["sql"])
        except StepLogError as exc:
            found.append(("bad-value", (index,) if isinstance(log, list) else (), str(exc), False))
    return found


def results_table(connection, name, rows, folder, *, create="CREATE TABLE"):
    """
    The results table `name` from rows of (payload, (row, status, result, error_code, error_message)), made with
    `create` (e.g. CREATE OR REPLACE TEMP TABLE) through a JSON file in `folder`.
    """
    path = os.path.join(folder, "%s.json" % name)
    if any(OUTCOME in (payload or {}) for payload, _ in rows):
        raise StepLogError("a column of the output is named %r, the results' own column: rename it" % OUTCOME)
    with open(path, "w", encoding="utf-8") as stream:
        for payload, (number, status, result, code, message) in rows:
            rejected = result if status == FAILED and isinstance(result, dict) else None   # {tag, then, error}
            outcome = {"status": status, "error_code": code, "error_message": message, "row": number + 1,
                       "result": None if result is None or rejected is not None else json.dumps(result, default=str),
                       "tag": (rejected or {}).get("tag"), "then": (rejected or {}).get("then"),
                       "error": json.dumps(rejected["error"], default=str) if (rejected or {}).get("error") else None}
            stream.write(json.dumps({**(payload or {}), "outcome": outcome}, default=str) + "\n")
    connection.execute(
        "%s %s AS SELECT * REPLACE (struct_pack(status := outcome.status::VARCHAR, error_code := "
        "outcome.error_code::VARCHAR, error_message := outcome.error_message::VARCHAR, result := "
        "outcome.result::JSON, \"row\" := outcome.\"row\"::BIGINT, tag := outcome.tag::VARCHAR, \"then\" := "
        "outcome.\"then\"::VARCHAR, error := outcome.error::JSON) AS outcome) FROM read_json(?, format = "
        "'newline_delimited', sample_size = -1)" % (create, quote_ident(name)), (path,))     # types from every row


def empty_results(connection, name, source, *, create="CREATE TABLE"):
    """The results table `name` of a batch that sent no row of the output: `source`'s columns and `outcome`."""
    connection.execute("%s %s AS SELECT *, NULL::%s AS %s FROM %s LIMIT 0" % (
        create, quote_ident(name), OUTCOME_TYPE, OUTCOME, source))


def pinned_results(connection, name, columns, *, create="CREATE TABLE"):
    """
    The results table `name` of a batch that sent no row of the output, from its columns pinned when the batch was
    built ([(column, DuckDB type)]): a later run has no steps to take them from. A type DuckDB cannot read is VARCHAR.
    """
    def make(typed):
        fields = ["NULL::%s AS %s" % (kind if typed else "VARCHAR", quote_ident(column)) for column, kind in columns]
        connection.execute("%s %s AS SELECT %s LIMIT 0" % (create, quote_ident(name), ", ".join(
            [*fields, "NULL::%s AS %s" % (OUTCOME_TYPE, OUTCOME)])))
    try:
        make(True)
    except duckdb.Error:
        make(False)


def _cannot_run(output, where, exc, redact):
    OUTPUT_LOG.warning("%s", redact("output %s: its %s: cannot run: %s" % (output, where, str(exc).splitlines()[0])))


def _log_one(connection, log, **options):
    """Runs one entry's SELECT (every row of the results without sql) and logs its rows."""
    if log.sql is not None:
        _one_select(log.sql)
    cursor = connection.execute(log.sql or "SELECT * FROM %s" % quote_ident(log.step))
    columns = [column[0] for column in cursor.description]
    found = cursor.fetchall()
    log_step_rows(log, columns, lambda n: found[:n], lambda: len(found), **options)


def log_outcomes(logs, rows, *, row_values=True, redact=None, constants=None):
    """
    Logs an apply output's `log:` entries (`logs`: its OutputLogs, in order) over the results of the rows a run sent
    (`rows`: (payload, outcome) pairs, the outcome as the state store records it: row, status, result, error_code,
    error_message). The results table is made once; an entry that cannot run is a warning, and the next one runs.
    """
    if not rows or not logs:
        return
    redact = redact or str
    try:
        quiet = duckdb.connect()                        # its limits and lock: unlogged; its queries: logged
        connection = logged(quiet, "output log")
        try:
            for statement in _LIMITS:
                quiet.execute(statement)
            with tempfile.TemporaryDirectory(prefix="sw-output-log-") as folder:
                results_table(connection, logs[0].step, rows, folder)
            for statement in _LOCK:
                quiet.execute(statement)
            for log in logs:
                try:
                    _log_one(connection, log, row_values=row_values, constants=constants, redact=redact)
                except (duckdb.Error, StepLogError) as exc:
                    _cannot_run(log.step, log.where, exc, redact)
        finally:
            connection.close()
    except (duckdb.Error, StepLogError, OSError) as exc:
        _cannot_run(logs[0].step, LOG_KEY, exc, redact)

