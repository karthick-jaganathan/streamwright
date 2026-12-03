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
Applies the migrations of a family of tables: the job state's (STATE: modules `NNNN_name.py` in this package), or a
plug-in's own (the console's), each module with VERSION, NAME, DESCRIPTION, get_statements(dialect, schema) and
apply(conn, dialect, schema), in version order, each once, recorded in the family's ledger (sw_migrations) under a
database lock so concurrent runners serialize. The initial migration may gain tables (TABLE_ORDER) before a release: a
store that applied it earlier lacks them, and applying creates them.
"""

import importlib
import logging
import pkgutil
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from sqlalchemy.schema import CreateTable

from streamwright.core.jobs.state.dialects import DEFAULT_SCHEMA, DIALECTS, Dialect
from streamwright.core.jobs.state.migrations import ddl
from streamwright.core.jobs.state.tables import get_tables, sqlalchemy_dialect
from streamwright.core.runtime.logs.lines import fields

__all__ = ["STATE", "MigrationRunner", "TableFamily"]

LOG = logging.getLogger("streamwright.jobs.state.migrations")

_MIGRATION_PATTERN = re.compile(r"^(\d{4})_(.+)$")


@dataclass(frozen=True)
class TableFamily:
    """
    Tables with migrations of their own: `name` (in messages: "the state tables"), `package` (its NNNN_name.py
    modules), `tables(schema)` ({name: Table}, the ledger among them), `ledger` (the table recording what was applied)
    and `migrate` (how a person applies them, said when they are pending).
    """
    name: str
    package: str
    tables: Callable[[str | None], dict[str, Any]]
    ledger: str
    migrate: str


STATE = TableFamily("state", "streamwright.core.jobs.state.migrations", get_tables, "sw_migrations",
                    "apply them first with `streamwright state migrate --url URL`, or let the run apply them: "
                    "--apply-state-migrations, or runtime.state.apply_migrations: true")


class MigrationRunner:
    """Ordered, idempotent migrations of a family of tables in a database (default: the job state's)."""

    def __init__(self, connect: Callable[[], Any], dialect: Dialect | str, schema: str | None = DEFAULT_SCHEMA,
                 catalog: str | None = None, *, target: str | None = None, read_only: bool = False,
                 family: TableFamily = STATE) -> None:
        """`target`: which database this is, without secrets (store.target), for the log lines; `read_only`: a
        reader's runner (SQLite takes no write lock to show the migrations)."""
        if isinstance(dialect, str):
            if dialect not in DIALECTS:
                raise ValueError("unknown state dialect %r" % (dialect,))
            dialect = DIALECTS[dialect]()
        self._connect, self._dialect, self._schema, self._catalog = connect, dialect, schema, catalog
        self._read_only, self.family = read_only, family
        self.target = target or "%s database" % dialect.name
        prefix, self._create_schema = dialect.namespace(schema, catalog)
        # SQLite keeps the sw_* tables unprefixed; elsewhere they live in the schema
        self._table_schema = None if dialect.name == "sqlite" else schema
        self._migrations_table = ("" if dialect.name == "sqlite" else prefix) + family.ledger

    @property
    def dialect(self) -> Dialect:
        return self._dialect

    @property
    def schema(self) -> str | None:
        return self._schema

    def _run(self, work: Callable[[Any], Any]) -> Any:
        conn = self._connect()
        try:
            if self._catalog and self._dialect.name == "duckdb":
                conn.execute('USE "%s"' % self._catalog)
            begin = (self._dialect.read_begin or self._dialect.begin) if self._read_only else self._dialect.begin
            if begin:
                conn.execute(begin)
            result = work(conn)
            conn.commit()
            return result
        except BaseException as error:
            try:
                conn.rollback()
            except Exception as exc:
                LOG.warning("%s migration rollback failed after %s: %s", self.family.name, type(error).__name__, exc)
            raise
        finally:
            try:
                conn.close()
            except Exception as exc:
                LOG.warning("%s migration connection close failed: %s", self.family.name, exc)

    def discover_migrations(self) -> list[Any]:
        """The migration modules of the family's package, in version order."""
        package, found = importlib.import_module(self.family.package), []
        for _, name, _ in pkgutil.iter_modules(package.__path__):
            match = _MIGRATION_PATTERN.match(name)
            if match:
                found.append((int(match.group(1)), importlib.import_module("%s.%s" % (package.__name__, name))))
        return [module for _, module in sorted(found, key=lambda item: item[0])]

    def latest_version(self) -> int:
        return self.discover_migrations()[-1].VERSION

    def _select(self, conn: Any, columns: str, suffix: str = "") -> list[tuple]:
        """Rows of sw_migrations, or [] while it does not exist."""
        try:
            return conn.execute("SELECT %s FROM %s%s" % (columns, self._migrations_table, suffix)).fetchall()
        except Exception:
            return []

    def get_applied_migrations(self, conn: Any = None) -> list[dict[str, Any]]:
        """The applied migrations: version, name, applied_at, store_id."""
        def work(c):
            return [{"version": int(row[0]), "name": str(row[1]), "applied_at": self._dialect.read_timestamp(row[2]),
                     "store_id": None if row[3] is None else str(row[3])}
                    for row in self._select(c, "version, name, applied_at, store_id", " ORDER BY version")]

        return work(conn) if conn is not None else self._run(work)

    def missing_tables(self, conn: Any = None) -> list[str]:
        """The tables of the initial migration a store that applied it lacks (added to it since); apply creates them."""
        def work(c):
            if 1 not in {m["version"] for m in self.get_applied_migrations(c)}:
                return []
            query, parameters = self._dialect.tables_query(self._table_schema, self._catalog)
            present = {str(row[0]).lower() for row in c.execute(self._dialect.placeholders(query),
                                                                 parameters).fetchall()}
            return [name for name in self.discover_migrations()[0].TABLE_ORDER if name not in present]

        return work(conn) if conn is not None else self._run(work)

    def pending(self) -> list[str]:
        """What apply would do: the initial migration's missing tables ("0001_... (sw_x, sw_y)") and the migrations
        not applied, by name."""
        def work(conn):
            applied = {m["version"] for m in self.get_applied_migrations(conn)}
            missing, migrations = self.missing_tables(conn), self.discover_migrations()
            return ((["%s (%s)" % (migrations[0].NAME, ", ".join(missing))] if missing else []) +
                    [module.NAME for module in migrations if module.VERSION not in applied])

        return self._run(work)

    def _missing_statements(self, missing):
        tables = self.family.tables(self._table_schema)
        return [statement for name in missing for statement in ddl.create_statements(self._dialect.name, tables[name])]

    def apply(self, dry_run: bool = False) -> list[dict[str, Any]]:
        """Applies the pending migrations (and creates the initial migration's missing tables); with dry_run, returns
        their statements instead."""
        migrations = self.discover_migrations()
        if dry_run:
            applied = {m["version"] for m in self.get_applied_migrations()}
            missing = self.missing_tables()
            created = [{"version": migrations[0].VERSION, "name": migrations[0].NAME,
                        "description": "Create the tables this store lacks: %s" % ", ".join(missing),
                        "statements": self._missing_statements(missing)}] if missing else []
            return created + [{"version": module.VERSION, "name": module.NAME,
                               "description": getattr(module, "DESCRIPTION", ""),
                               "statements": module.get_statements(self._dialect.name, schema=self._table_schema)}
                              for module in migrations if module.VERSION not in applied]

        def work(conn):
            if self._dialect.migration_lock:
                row = conn.execute(self._dialect.placeholders(self._dialect.migration_lock),
                                   (self._schema or "",)).fetchone()
                if not self._dialect.migration_locked(row):
                    raise RuntimeError("could not take the state schema migration lock")
            if self._create_schema:
                conn.execute(self._create_schema)
            table = self.family.tables(self._table_schema)[self.family.ledger]
            conn.execute(str(CreateTable(table, if_not_exists=True).compile(
                dialect=sqlalchemy_dialect(self._dialect.name))).strip())
            applied = {m["version"]: m for m in self.get_applied_migrations(conn)}
            pending = [module for module in migrations if module.VERSION not in applied]
            records = self._create_missing(conn, migrations[0], applied)
            if pending:
                LOG.info("applying %d %s migration(s) to %s: %s", len(pending), self.family.name, self.target,
                         ", ".join(module.NAME for module in pending),
                         extra=fields(event="%s_migrations" % self.family.name, database=self.target,
                                      status="applying"))
            for module in pending:
                started = time.monotonic()
                store_id = module.apply(conn, self._dialect, schema=self._table_schema)
                conn.execute(self._dialect.placeholders(
                    "INSERT INTO %s (version, name, applied_at, store_id, created_at, updated_at) VALUES (?, ?, %s, ?, "
                    "%s, %s)" % (self._migrations_table, self._dialect.now, self._dialect.now, self._dialect.now)),
                    (module.VERSION, module.NAME, store_id))
                elapsed = time.monotonic() - started
                LOG.info("%s migration %s (version %d) applied to %s in %.2f s; store id %s", self.family.name,
                         module.NAME, module.VERSION, self.target, elapsed, store_id,
                         extra=fields(event="%s_migration" % self.family.name, database=self.target, status="applied",
                                      duration_ms=round(elapsed * 1000)))
                records.append({"version": module.VERSION, "name": module.NAME, "store_id": store_id})
            return records

        return self._run(work)

    def _create_missing(self, conn, initial, applied):
        """Creates the initial migration's tables a store lacks (a record, as apply's), under apply's lock."""
        missing = self.missing_tables(conn)
        if not missing:
            return []
        LOG.info("creating %s of %s in %s: added after this store applied it", ", ".join(missing), initial.NAME,
                 self.target, extra=fields(event="%s_migrations" % self.family.name, database=self.target,
                                           status="creating"))
        ddl.execute(conn, self._dialect, self._missing_statements(missing))
        return [{"version": initial.VERSION, "name": initial.NAME, "store_id": applied[initial.VERSION]["store_id"],
                 "created": missing}]

    def show(self) -> list[dict[str, Any]]:
        """Every migration with whether (and when) it was applied."""
        applied = {m["version"]: m for m in self.get_applied_migrations()}
        return [{"version": module.VERSION, "name": module.NAME, "description": getattr(module, "DESCRIPTION", ""),
                 "applied": module.VERSION in applied,
                 "applied_at": applied[module.VERSION]["applied_at"] if module.VERSION in applied else None,
                 "store_id": applied[module.VERSION]["store_id"] if module.VERSION in applied else None}
                for module in self.discover_migrations()]

    def check(self) -> bool:
        """True when every migration is applied and the store has all their tables."""
        return not self.pending()

    def store_id(self) -> str | None:
        """The store's persistent identity (recorded by migration 1), or None before it is applied."""
        rows = self._run(lambda conn: self._select(conn, "store_id", " WHERE version = 1"))
        return str(rows[0][0]) if rows and rows[0][0] is not None else None

    def schema_version(self) -> int | None:
        """The highest applied migration version, or None."""
        rows = self._run(lambda conn: self._select(conn, "MAX(version)"))
        return int(rows[0][0]) if rows and rows[0][0] is not None else None
