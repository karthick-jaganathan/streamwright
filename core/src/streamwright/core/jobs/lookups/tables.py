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
Lookup rows as tables, and the `sql` lookup. A lookup's rows (`Rows`: dicts that keep their columns even when there are
none) are loaded into an in-memory DuckDB that holds only them: no files and no network (external access off, its
configuration locked). The `sql` lookup joins, filters and sorts its `tables` there with one query (`:name` parameters
bound as a database lookup's) and may log a SELECT over them (`log:`, a step log's shape); a `files` lookup's `sql`
shapes its listing (the table `files`) the same way.

Column types: the lookup's own (a files listing's are fixed), else from the values (booleans, integers, floats,
decimals, dates and times, bytes, objects and lists as JSON), else VARCHAR; a column of mixed values is VARCHAR text.
"""

import datetime
import decimal
import json
import logging
import re

import duckdb

from streamwright.core.io.sandbox import DuckDBSandbox, message
from streamwright.core.jobs.lookups.extract import LookupFailedError
from streamwright.core.jobs.step_log import StepLog, StepLogError, log_step_rows
from streamwright.core.sql.quote import quote_ident

__all__ = ["LookupLog", "Rows", "bind_params", "query_tables", "sql_lookup", "table_rows"]

LOG = logging.getLogger("streamwright.lookups")
_PARAM = re.compile(r"(\bIN\s*)?(?<![:\w]):([A-Za-z_][A-Za-z0-9_]*)", re.IGNORECASE)
_DECIMAL = "DECIMAL(38, 10)"
_KINDS = ((bool, "BOOLEAN"), (int, "BIGINT"), (float, "DOUBLE"), (decimal.Decimal, _DECIMAL),   # bool before int
          (datetime.datetime, None), (datetime.date, "DATE"), (datetime.time, "TIME"),         # datetime before date
          ((bytes, bytearray), "BLOB"), ((dict, list), "JSON"))


class Rows(list):
    """A lookup's rows ({column: value}) with its columns [(name, DuckDB type or None)], kept when there are none."""

    def __init__(self, rows=(), columns=()):
        super().__init__(rows)
        self.columns = tuple(columns)


class LookupLog(StepLog):
    """A `sql` lookup's `log:` (a step log's message, level and max_rows, and an optional SELECT over its tables)."""

    kind, logger, event = "lookup", LOG, "lookup_log"

    def __init__(self, lookup, spec):
        super().__init__(lookup, spec)
        self.sql = spec.get("sql")


def bind_params(query, params):
    """
    `:name` parameters as `?` placeholders. After IN, a list expands to (?, ?, ...) and an empty or missing one to
    (NULL); elsewhere (e.g. `:ids IS NULL`) a list binds as its comma-joined text, an empty one as NULL.
    """
    args = []

    def one(match):
        value = params.get(match.group(2))
        if match.group(1):
            values = list(value) if isinstance(value, (list, tuple)) else [] if value is None else [value]
            args.extend(values)
            return match.group(1) + ("(%s)" % ", ".join("?" * len(values)) if values else "(NULL)")
        if isinstance(value, (list, tuple)):
            value = ",".join(map(str, value)) or None
        args.append(value)
        return "?"

    return _PARAM.sub(one, query), args


def table_rows(name, value):
    """A lookup's value as Rows: rows as they are, a list of objects, or one object (one row)."""
    if isinstance(value, Rows):
        return value
    rows = value if isinstance(value, list) else [value] if isinstance(value, dict) else None
    if rows is None or not all(isinstance(row, dict) for row in rows):
        raise LookupFailedError("lookup %r is not rows (a list of objects, or one object): it cannot be a table" % name)
    return Rows(rows, [(column, None) for column in dict.fromkeys(key for row in rows for key in row)])


def _kind(value):
    for types, kind in _KINDS:
        if isinstance(value, types):
            return kind or ("TIMESTAMPTZ" if value.tzinfo is not None else "TIMESTAMP")
    return "VARCHAR"


def _column_type(values):
    kinds = {_kind(value) for value in values if value is not None}
    if len(kinds) == 1:
        return kinds.pop()
    if kinds <= {"BIGINT", "DOUBLE"} and kinds:
        return "DOUBLE"
    if kinds <= {"BIGINT", _DECIMAL} and kinds:
        return _DECIMAL
    return "VARCHAR"


def _value(kind, value):
    if value is None:
        return None
    if kind == "JSON":
        return json.dumps(value, default=str)
    return str(value) if kind == "VARCHAR" and not isinstance(value, str) else value


class _Sandbox:
    """An in-memory DuckDB holding only the tables loaded into it."""

    def __init__(self):
        self.sandbox = DuckDBSandbox(provider="lookups")
        self.sandbox.lock()
        self.con = self.sandbox.connection

    def load(self, name, rows):
        columns = [(column, kind or _column_type([row.get(column) for row in rows])) for column, kind in rows.columns]
        if not columns:
            raise LookupFailedError("table %r has no column" % name)
        table = quote_ident(name)
        self.con.execute("CREATE TABLE %s (%s)" % (table, ", ".join(
            "%s %s" % (quote_ident(column), kind) for column, kind in columns)))
        if rows:
            self.con.execute("INSERT INTO %s SELECT %s" % (table, ", ".join(
                "unnest(?::%s[])" % kind for _, kind in columns)),
                [[_value(kind, row.get(column)) for row in rows] for column, kind in columns])

    def query(self, sql, args=()):
        cursor = self.con.execute(sql, list(args))
        names = [column[0] for column in cursor.description]
        return Rows([dict(zip(names, row, strict=True)) for row in cursor.fetchall()],
                    [(column[0], str(column[1])) for column in cursor.description])

    def close(self):
        self.sandbox.close()


def query_tables(name, tables, sql, params=None, log=None, *, redact=None, row_values=True):
    """
    The Rows of `sql` over `tables` ({table: rows}) in a sandbox of their own, after logging `log` (a LookupLog) over
    the same tables. LookupFailedError names the lookup and the database's reason (redacted; without `row_values`
    only its kind: the database's message may quote a value).
    """
    sandbox = _Sandbox()
    try:
        for table, rows in tables.items():
            sandbox.load(table, rows)
        if log is not None:
            found = sandbox.query(*bind_params(log.sql or sql, params or {}))
            log_step_rows(log, [column for column, _ in found.columns],
                          lambda n: [tuple(row.values()) for row in found[:n]], lambda: len(found),
                          row_values=row_values, redact=redact)
        return sandbox.query(*bind_params(sql, params or {}))
    except duckdb.Error as exc:
        reason = message(exc) if row_values else "%s (row values are not shown)" % type(exc).__name__
        raise LookupFailedError("lookup %r: %s" % (name, (redact or str)(reason))) from None
    except StepLogError as exc:
        raise LookupFailedError("lookup %r: log: %s" % (name, exc)) from None
    finally:
        sandbox.close()


def sql_lookup(name, spec, context):
    """A `sql` lookup's value: its query's rows (rows: many), or its one row (rows: one)."""
    tables = {table: table_rows(table, context.lookup(table)) for table in spec.get("tables") or ()}
    log = LookupLog(name, spec["log"]) if isinstance(spec.get("log"), dict) else None
    rows = query_tables(name, tables, spec["query"], context.render(spec.get("params")) or {}, log,
                        redact=context.redact, row_values=context.row_values)
    if spec.get("rows", "one") == "many":
        return rows
    if len(rows) != 1:
        raise LookupFailedError("lookup %r: the query returned %d rows (rows: one needs exactly one)" % (
            name, len(rows)))
    return rows[0]
