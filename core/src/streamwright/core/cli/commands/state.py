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
`streamwright state`: the bookkeeping of every job - DuckDBJob and SparkJob alike - in its state database, named by
--url (or $STREAMWRIGHT_STATE_URL): no job manifest, no config.

    list        the newest batches: job, job id, status, scope, run request id, rows written, outbox rows by status
    show        one batch (JOB_ID) or a run's batches (--request-id): pinned manifest, receipts, every row's outcome
    retry       a failed batch resumes from the status it failed in at the job's next run
    abandon     a batch is given up: its scope runs new batches again
    forget-key  a job key's finished batches no longer stop a run with that key in their scope
    ack         a problem the console lists under Needs attention moves to Acknowledged (unack undoes it; acks lists)
    cache       call steps' cached answers (cache: {scope: store}): list, or clear a job's (or step's)
    resend      an apply output's held rows (unknown outcome) are sent again at the next run
    skip        an apply output's held rows are marked failed (UNKNOWN_OUTCOME)
    leases      a job's lease tokens
    runs        the run history: every run of a job, its outcome, and the failures no batch holds
    purge       a job's old completed, abandoned and skipped batches and old runs are deleted (sequences are kept)
    migrations  every migration of the state tables: applied or pending
    migrate     the pending migrations are applied
    check       exit 0 when the tables are current, 1 when a migration is pending
"""

import argparse
from types import MappingProxyType

from streamwright.core.cli.help_format import DescriptionFormatter
from streamwright.core.cli.state_acks import cmd_ack, cmd_acks, cmd_unack
from streamwright.core.cli.state_batches import (
    cmd_change,
    cmd_forget_key,
    cmd_keys,
    cmd_leases,
    cmd_list,
    cmd_purge,
    cmd_show,
)
from streamwright.core.cli.state_cache import cmd_cache_clear, cmd_cache_list
from streamwright.core.cli.state_migrations import check, cmd_check, cmd_migrate, cmd_migrations, migrate, migrations
from streamwright.core.cli.state_runs import cmd_runs
from streamwright.core.config.inputs import InputError, parse_age
from streamwright.core.jobs.state.url import ENV_STATE_URL

__all__ = ["check", "cmd_ack", "cmd_acks", "cmd_cache_clear", "cmd_cache_list", "cmd_change", "cmd_check",
           "cmd_forget_key", "cmd_leases", "cmd_list", "cmd_migrate", "cmd_migrations", "cmd_purge", "cmd_runs",
           "cmd_show", "cmd_unack", "migrate", "migrations", "purge_age", "register"]


_DESCRIPTION = """\
The bookkeeping of every job - DuckDBJob and SparkJob alike - in its state database (runtime.state: the sw_* tables),
named by --url or $%s: no job manifest and no config. list and show read the batches and each batch's rows (their
outcome: applied or failed, the vendor's result or error), by job id or by the request id of the run that made them
(`req=sw_...` on its log lines); retry, abandon, resend and skip settle a batch; forget-key lets a job key run
again; ack moves a problem the console shows out of Needs attention (unack, acks); leases and purge look after a
job; migrations, migrate and check look after the tables (a run applies them only with --apply-state-migrations or
runtime.state.apply_migrations: true).""" % ENV_STATE_URL

_URL_HELP = ("the state database: sqlite:///state.db (relative to the working folder), sqlite:////abs/state.db, "
             "duckdb:///state.duckdb (?catalog=NAME), postgresql://user:pass@host:5432/db?schema=streamwright "
             "(other parameters, e.g. sslmode, go to the driver), mysql://user:pass@host:3306/db (the tables live in "
             "database db); percent-encode special characters in the user and password (default: $%s)"
             % ENV_STATE_URL)

_CHANGES = MappingProxyType({
    "retry": ("retry a failed batch: it resumes from the status it failed in, with the config values and lock tokens "
              "it pinned, at the job's next run (run the job to resume it); it counts one more attempt, whatever "
              "runtime.state.max_job_attempts says", "retry"),
    "abandon": ("give a batch up: its scope runs new batches again; what it wrote stays", "abandon"),
    "resend": ("send an apply output's held rows again at the next run: a run stopped mid-call, their outcome is "
               "unknown and the operation is not idempotent; check the vendor first (they may be applied twice)",
               "resend"),
    "skip": ("mark an apply output's held rows (unknown outcome) failed with UNKNOWN_OUTCOME: the next run carries on "
             "without them", "skip"),
})


def purge_age(text):
    """An age (purge --older-than, runs --since): days as a number (30), or a duration (30d, 12h)."""
    try:
        return parse_age(text)
    except InputError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


# * --------
# * commands
# * --------

def register(subparsers):
    """Register the `state` command and its subcommands."""
    parser = subparsers.add_parser(
        "state",
        help="the bookkeeping of every job in its state database (--url): list and show batches and their rows, "
             "retry, abandon, resend, skip, forget-key, ack, leases, purge, cache; the tables' migrations",
        description=_DESCRIPTION,
        formatter_class=DescriptionFormatter,
    )
    sub = parser.add_subparsers(dest="state_action", required=True, metavar="ACTION")
    raw = DescriptionFormatter

    p_list = sub.add_parser("list", help="the newest batches of every job (or of one)", formatter_class=raw,
                            description="List the newest batches, newest first: job, job id, status, scope, the run's "
                                        "request id, last update, the rows written to tables and files (WRITTEN), "
                                        "the outbox rows by status - apply rows (applied, failed, in_flight, ...) "
                                        "and events (OUTBOX) - and the error.\n\n"
                                        "  streamwright state list --url sqlite:///state.db\n"
                                        "  streamwright state list --url sqlite:///state.db --job orders --status "
                                        "failed\n"
                                        "  streamwright state list --url sqlite:///state.db --job orders --scope "
                                        "client:a --limit 1    # the newest batch of a scope\n"
                                        "  streamwright state list --url sqlite:///state.db --request-id sw_EUAh...")
    _add_url_options(p_list)
    p_list.add_argument("--job", metavar="NAME", help="only this job's batches (its `name`)")
    p_list.add_argument("--scope", metavar="TEXT", help="only this runtime.state.scope (\"\" for none)")
    p_list.add_argument("--status", metavar="STATUS",
                        help="only batches in this status (e.g. failed, completed, abandoned)")
    p_list.add_argument("--request-id", metavar="ID",
                        help="only the batches the run with this request id made or resumed (`req=sw_...` in its log "
                             "lines)")
    p_list.add_argument("--limit", type=int, default=20, metavar="N", help="the most batches to list (default: 20)")
    p_list.add_argument("--json", action="store_true", help="one JSON object per batch instead of a table")
    p_list.set_defaults(command_handler=cmd_list)

    p_show = sub.add_parser("show", help="one batch and every row's outcome, by job id or run request id",
                            formatter_class=raw,
                            description="Show one batch - its pinned manifest, lock tokens, metrics, output receipts "
                                        "and outbox rows (each row's status, attempts, the vendor's result or error "
                                        "code and message) - by job id (one JSON object), or the batches of a run by "
                                        "its request id (a JSON list: a run can make several).\n\n"
                                        "  streamwright state show --url sqlite:///state.db orders-f4bab560-00000004\n"
                                        "  streamwright state show --url sqlite:///state.db --request-id sw_EUAh...")
    _add_url_options(p_show)
    _add_job_id(p_show, required=False)
    p_show.add_argument("--request-id", metavar="ID",
                        help="the request id of the run (`req=sw_...` in its log lines): the batches it made or "
                             "resumed")
    p_show.set_defaults(command_handler=cmd_show)

    for action, (text, _) in _CHANGES.items():
        p_change = sub.add_parser(action, help=text.split(":")[0], description=text[0].upper() + text[1:] + ".",
                                  formatter_class=raw)
        _add_url_options(p_change)
        _add_job_id(p_change, required=True)
        if action in ("resend", "skip"):
            p_change.add_argument("--output", metavar="NAME",
                                  help="only this apply output's rows (default: every output)")
        p_change.set_defaults(command_handler=cmd_change)

    _add_keys(sub)
    _add_acks(sub)
    _add_cache(sub)

    p_leases = sub.add_parser("leases", help="a job's leases held now: owner, epoch, expiry", formatter_class=raw,
                              description="List the lease tokens of a job a run holds (scope:<lease or scope> and "
                                          "lock tokens): its owner (<run id>/<host>:<pid>:<random>), epoch and "
                                          "expiry. A row lives while it is held; an expired one is a run that died "
                                          "(the next run takes it over; purge deletes it).")
    _add_url_options(p_leases)
    p_leases.add_argument("--job", metavar="NAME", required=True, help="the job (its `name`)")
    p_leases.add_argument("--json", action="store_true", help="the leases as a JSON list")
    p_leases.set_defaults(command_handler=cmd_leases)

    _add_runs(sub)
    p_purge = sub.add_parser("purge", help="delete a job's old completed, abandoned and skipped batches",
                             formatter_class=raw,
                             description="Delete a job's completed, abandoned and skipped batches with their receipts "
                                         "and outbox rows (its numbers are kept; a scope's latest completed batch "
                                         "stays while it carries bookmarks to the next), and, without --scope, its "
                                         "call steps' cached answers expired before the age, its runs that ended "
                                         "before it, its job keys past keep_job_keys and the lease rows of runs "
                                         "that died before it.")
    _add_url_options(p_purge)
    p_purge.add_argument("--job", metavar="NAME", required=True, help="the job (its `name`)")
    p_purge.add_argument("--older-than", type=purge_age, metavar="AGE",
                         help="batches last updated longer ago than this: days (30) or a duration (30d, 12h); "
                              "default 30 days")
    p_purge.add_argument("--scope", metavar="TEXT", help="only this runtime.state.scope; default: every scope")
    p_purge.set_defaults(command_handler=cmd_purge)

    p_migrations = sub.add_parser("migrations", help="every migration: applied or not, when, and the store identity",
                                  formatter_class=raw,
                                  description="List every migration, applied or pending, with when it was applied, "
                                              "and the store id it was applied to.\n\n"
                                              "  streamwright state migrations --url mysql://sw@db:3306/etl")
    _add_url_options(p_migrations)
    p_migrations.set_defaults(command_handler=cmd_migrations)

    p_migrate = sub.add_parser("migrate", help="apply the pending migrations (idempotent; concurrent runs wait for "
                                               "one another)", formatter_class=raw,
                               description="Create the state tables, or upgrade them: apply the pending migrations "
                                           "in order, each in its own transaction. It is idempotent, and concurrent "
                                           "runs wait for one another.\n\n"
                                           "  streamwright state migrate --url postgresql://sw@db:5432/etl\n"
                                           "  streamwright state migrate --url sqlite:///state.db --dry-run")
    _add_url_options(p_migrate)
    p_migrate.add_argument("--dry-run", action="store_true",
                           help="print the SQL of the pending migrations instead of applying them")
    p_migrate.set_defaults(command_handler=cmd_migrate)

    p_check = sub.add_parser("check", help="exit 0 when every migration is applied, 1 when one is pending (for "
                                           "deployment checks)", formatter_class=raw,
                             description="Check that the state tables are current, for deployment pipelines: exit 0 "
                                         "when every migration is applied, 1 when one is pending (run migrate), 2 "
                                         "when the URL is missing or invalid.\n\n"
                                         "  streamwright state check --url \"$STREAMWRIGHT_STATE_URL\" || exit 1")
    _add_url_options(p_check)
    p_check.set_defaults(command_handler=cmd_check)


def _add_keys(sub):
    """`state forget-key | keys`."""
    raw = DescriptionFormatter
    p_forget = sub.add_parser("forget-key", help="let a job key run again: its finished batches stop holding it",
                              formatter_class=raw,
                              description="A batch with a job key (--job-key, runtime.state.job_key) runs once per "
                                          "scope (or once in the whole job, runtime.state.job_key_unique: job): a "
                                          "later run with the key does nothing. A batch abandoned having sent "
                                          "nothing lets its key go by itself; forget-key lets go of a key whose "
                                          "batch completed or sent something (its history stays), so the job's "
                                          "next run with it runs again. An unfinished batch with the key is retried "
                                          "or abandoned first.\n\n"
                                          "  streamwright state forget-key --url sqlite:///state.db --job feeds "
                                          "--scope account:1001:feed:9f2c 20261017:4096")
    _add_url_options(p_forget)
    p_forget.add_argument("key", metavar="KEY", help="the job key, as `state show` shows it (job_key)")
    p_forget.add_argument("--job", metavar="NAME", required=True, help="the job (its `name`)")
    p_forget.add_argument("--scope", metavar="TEXT", help="where the key is unique: its batch's runtime.state.scope "
                                                          "(default: none, or a key unique in the whole job)")
    p_forget.set_defaults(command_handler=cmd_forget_key)

    p_keys = sub.add_parser("keys", help="a job's job keys: the batch that claimed each, held or done",
                            formatter_class=raw,
                            description="List a job's job keys, newest first: where each is unique (its scope, or "
                                        "<job> with job_key_unique: job), the batch that claimed it, held (that "
                                        "batch is unfinished) or done, and until when a done key is kept "
                                        "(keep_job_keys; - for good). A key outlives its batch: purge deletes a "
                                        "batch, not the fact that its work was done.")
    _add_url_options(p_keys)
    p_keys.add_argument("--job", metavar="NAME", required=True, help="the job (its `name`)")
    p_keys.add_argument("--scope", metavar="TEXT", help="only the keys unique in this scope (\"\" for the whole job)")
    p_keys.add_argument("--limit", type=int, default=100, metavar="N", help="the most keys to list (default: 100)")
    p_keys.add_argument("--json", action="store_true", help="the keys as a JSON list")
    p_keys.set_defaults(command_handler=cmd_keys)


def _add_acks(sub):
    """`state ack | unack | acks`."""
    raw = DescriptionFormatter
    p_ack = sub.add_parser("ack", help="acknowledge a problem: the console lists it under Acknowledged, not Needs "
                                       "attention", formatter_class=raw,
                           description="Acknowledge a problem the console lists under Needs attention - a failed, "
                                       "held, interrupted or rejected batch (by its job id) or a failed run (by its "
                                       "run id) - so it is listed under Acknowledged, with who (user@host; under sudo, "
                                       "the person who ran it), when and the note. "
                                       "Nothing else changes: the batch keeps its status, its job key and its "
                                       "retries. It holds while the problem is the same: a retry, resend or skip of "
                                       "the batch drops it, and a later failure is a new batch or run, so it shows "
                                       "again. With --job alone: every item of the job that needs attention now - "
                                       "its scopes whose newest batch failed, was abandoned or has rejected rows, "
                                       "and its failed run - but held ones, which need resend or skip each.\n\n"
                                       "  streamwright state ack --url sqlite:///state.db orders-f4bab560-00000004 "
                                       "--note \"vendor outage\"\n"
                                       "  streamwright state ack --url sqlite:///state.db --job feeds --note \"old "
                                       "scope formats\"")
    _add_url_options(p_ack)
    _add_target(p_ack, "every item of the job that needs attention now, held ones aside")
    p_ack.add_argument("--note", metavar="TEXT", help="why, as the console shows it (at most 500 characters)")
    p_ack.set_defaults(command_handler=cmd_ack)

    p_unack = sub.add_parser("unack", help="undo an acknowledgement: the item shows under Needs attention again",
                             formatter_class=raw,
                             description="Undo an acknowledgement: the item shows under Needs attention again while "
                                         "it needs a person. With --job alone: every acknowledgement of the job.\n\n"
                                         "  streamwright state unack --url sqlite:///state.db "
                                         "orders-f4bab560-00000004\n"
                                         "  streamwright state unack --url sqlite:///state.db --job feeds")
    _add_url_options(p_unack)
    _add_target(p_unack, "every acknowledgement of the job")
    p_unack.set_defaults(command_handler=cmd_unack)

    p_acks = sub.add_parser("acks", help="the acknowledgements: who acknowledged which problem, when and why",
                            formatter_class=raw,
                            description="List the acknowledgements, newest first: job, the batch's job id or the "
                                        "run's id, the problem acknowledged (failed, held, interrupted, rejected or "
                                        "run), scope, who, when and the note.\n\n"
                                        "  streamwright state acks --url sqlite:///state.db --job feeds")
    _add_url_options(p_acks)
    p_acks.add_argument("--job", metavar="NAME", help="only this job's acknowledgements")
    p_acks.add_argument("--json", action="store_true", help="one JSON object per acknowledgement instead of a table")
    p_acks.set_defaults(command_handler=cmd_acks)


def _add_target(parser, whole):
    parser.add_argument("target", nargs="?", metavar="JOB_ID|RUN_ID",
                        help="a batch's job id (as `state list` shows it) or a run's id (as `state runs` shows it)")
    parser.add_argument("--job", metavar="NAME", help="the job: alone, %s; with an id, the job when the id is in "
                                                      "several jobs" % whole)


def _add_cache(sub):
    """`state cache list | clear`."""
    raw = DescriptionFormatter
    p_cache = sub.add_parser("cache", help="call steps' cached answers (cache: {scope: store}): list or clear",
                             formatter_class=raw,
                             description="The answers call steps keep in the state store (cache: {scope: store}): "
                                         "list them, or clear a job's (or one step's) so the next call fetches "
                                         "again. `purge` also drops a job's answers expired before its age.\n\n"
                                         "  streamwright state cache list --url sqlite:///state.db --job feeds\n"
                                         "  streamwright state cache clear --url sqlite:///state.db --job feeds "
                                         "--step conversion_actions")
    cache_sub = p_cache.add_subparsers(dest="cache_action", required=True, metavar="ACTION")
    p_cache_list = cache_sub.add_parser("list", help="the cached answers: step, state, records, parts, size, expiry")
    _add_url_options(p_cache_list)
    p_cache_list.add_argument("--job", metavar="NAME", help="only this job's answers")
    p_cache_list.add_argument("--json", action="store_true", help="one JSON object per answer instead of a table")
    p_cache_list.set_defaults(command_handler=cmd_cache_list)
    p_cache_clear = cache_sub.add_parser("clear", help="delete a job's cached answers (of one step)")
    _add_url_options(p_cache_clear)
    p_cache_clear.add_argument("--job", metavar="NAME", required=True, help="the job (its `name`)")
    p_cache_clear.add_argument("--step", metavar="NAME", help="only this call step's answers")
    p_cache_clear.set_defaults(command_handler=cmd_cache_clear)


def _add_runs(sub):
    """`state runs`."""
    p_runs = sub.add_parser("runs", help="the run history: every run of a job and the failures no batch holds",
                            formatter_class=DescriptionFormatter,
                            description="List the runs, newest first: job, run id (the request id of its log lines), "
                                        "status (succeeded, failed, skipped), start, duration, batches, fan-out "
                                        "passes (failed), the failures no batch holds (UNBATCHED: a run, or a pass, "
                                        "that failed before it had a batch - a lookup that cannot reach its "
                                        "database) and the error. A run is recorded when it ends.\n\n"
                                        "  streamwright state runs --url sqlite:///state.db --job feeds\n"
                                        "  streamwright state runs --url sqlite:///state.db --status failed "
                                        "--since 1d\n"
                                        "  streamwright state runs --url sqlite:///state.db --run-id sw_EUAh...   # "
                                        "what failed in it, as JSON")
    _add_url_options(p_runs)
    p_runs.add_argument("--job", metavar="NAME", help="only this job's runs (its `name`)")
    p_runs.add_argument("--status", choices=("succeeded", "failed", "skipped", "busy"),
                        help="only runs that ended so (busy: another run held their lease)")
    p_runs.add_argument("--since", type=purge_age, metavar="AGE",
                        help="only runs started within this age: days (7) or a duration (7d, 12h)")
    p_runs.add_argument("--limit", type=int, default=20, metavar="N", help="the most runs to list (default: 20)")
    p_runs.add_argument("--json", action="store_true", help="one JSON object per run instead of a table")
    p_runs.add_argument("--run-id", metavar="ID", help="one run as JSON, with what failed in it: its fan_out passes "
                                                       "and items, and their errors")
    p_runs.set_defaults(command_handler=cmd_runs)


def _add_url_options(parser: argparse.ArgumentParser):
    parser.add_argument("--url", metavar="URL", help=_URL_HELP)
    parser.add_argument(
        "--schema",
        metavar="SCHEMA",
        help="the schema of the tables, overriding the URL's ?schema= (default: streamwright; MySQL: the URL's "
             "database; SQLite keeps the tables unprefixed)",
    )


def _add_job_id(parser, *, required):
    parser.add_argument("job_id", nargs=None if required else "?", metavar="JOB_ID",
                        help="the batch's job id, as `state list` shows it")
    parser.add_argument("--job", metavar="NAME", help="the job (its `name`), when a job id is in several jobs")
