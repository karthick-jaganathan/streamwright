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

"""`streamwright state migrations | migrate | check`: the state tables' migrations, applied or pending."""

import sys

from streamwright.core.jobs.state.url import migration_runner_for_url

__all__ = ["check", "cmd_check", "cmd_migrate", "cmd_migrations", "migrate", "migrations"]

SUCCESS = 0
FAILURE = 1
INVALID_INPUT = 2


def _runner(args, existing=True):
    """The URL's MigrationRunner (None: the error is written). `existing`: a SQLite or DuckDB file must be there (only
    a real migrate creates one)."""
    try:
        return migration_runner_for_url(args.url, schema=args.schema, existing=existing)
    except (ValueError, ImportError) as exc:
        sys.stderr.write("streamwright state: %s\n" % exc)
        return None


def migrate(runner, dry_run=False) -> int:
    """Applies a store's pending migrations (or prints their SQL); the exit code."""
    if dry_run:
        plan = runner.apply(dry_run=True)
        if not plan:
            sys.stdout.write("The state tables in %s are up to date: no pending migrations.\n" % runner.target)
        else:
            sys.stdout.write("-- State database: %s\n" % runner.target)
        for item in plan:
            sys.stdout.write("-- Migration %s: %s\n" % (item["name"], item.get("description") or ""))
            sys.stdout.writelines("%s;\n\n" % statement for statement in item["statements"])
        return SUCCESS
    try:
        applied = runner.apply()
    except Exception as exc:  # the database's own error (permissions, connection, ...)
        sys.stderr.write("streamwright state migrate: %s\n" % exc)
        return FAILURE
    if not applied:
        sys.stdout.write("The state tables in %s are up to date: no migrations to apply.\n" % runner.target)
    for record in applied:
        if record.get("created"):
            sys.stdout.write("Created %s of migration %s in %s (store id %s)\n" % (
                ", ".join(record["created"]), record["name"], runner.target, record["store_id"]))
        else:
            sys.stdout.write("Applied migration %s to %s (store id %s)\n" % (record["name"], runner.target,
                                                                           record["store_id"]))
    return SUCCESS


def migrations(runner) -> int:
    """Lists every migration: applied or not, when, and the store identity."""
    records = runner.show()
    sys.stdout.write("State database: %s\n" % runner.target)
    sys.stdout.write("%-8s %-25s %-9s %-26s %s\n" % ("Version", "Name", "Applied", "Applied at", "Store id"))
    for record in records:
        sys.stdout.write("%-8s %-25s %-9s %-26s %s\n" % (
            record["version"], record["name"], "yes" if record["applied"] else "no", record["applied_at"] or "",
            record["store_id"] or ""))
    missing = runner.missing_tables()
    if missing:
        sys.stdout.write("The store lacks %s, added to %s since it was applied (run migrate)\n" % (
            ", ".join(missing), records[0]["name"]))
    return SUCCESS


def check(runner) -> int:
    """Exit 0 when every migration is applied and the store has their tables, 1 (listing what is pending) otherwise."""
    pending = runner.pending()
    if pending:
        sys.stdout.write("The state tables in %s need migrations: %s (run migrate)\n" % (runner.target,
                                                                                        ", ".join(pending)))
        return FAILURE
    sys.stdout.write("The state tables in %s are up to date.\n" % runner.target)
    return SUCCESS


def cmd_migrate(args) -> int:
    runner = _runner(args, existing=args.dry_run)
    return INVALID_INPUT if runner is None else migrate(runner, args.dry_run)


def cmd_migrations(args) -> int:
    runner = _runner(args)
    return INVALID_INPUT if runner is None else migrations(runner)


def cmd_check(args) -> int:
    runner = _runner(args)
    return INVALID_INPUT if runner is None else check(runner)
