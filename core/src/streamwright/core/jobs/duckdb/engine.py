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
Running and validating `kind: DuckDBJob` manifests.

`run_job` checks the job (credential-free), resolves its inputs, sets up a Session with an adapter per connection,
opens the bookkeeping store (runtime.state; an in-memory one when the job declares none, which keeps no state
between runs) and hands the batches to the shared Runner with a DuckDBExecutor. A job with a consume step gets its
broker as the Runner's consumer (and its publish outputs' brokers as publishers), so `mode` can drain, follow or
process what is available now. Secret values never leave in an
error, a log line of this engine or the state store: they are redacted.
"""

import logging
from collections.abc import Mapping

from streamwright.core.config.inputs import secrets_from_env
from streamwright.core.jobs import validate as job_validation
from streamwright.core.jobs.apply.delivery import Applier, apply_calls
from streamwright.core.jobs.call_cache import call_caches
from streamwright.core.jobs.duckdb.executor import DuckDBExecutor
from streamwright.core.jobs.duckdb.loading import discover_adapters, load_adapters
from streamwright.core.jobs.duckdb.reads import catalogs_named
from streamwright.core.jobs.duckdb.responses import DeliveredResponses
from streamwright.core.jobs.duckdb.results import RunResult, combine_passes, pass_result
from streamwright.core.jobs.duckdb.rules import DuckDBRules
from streamwright.core.jobs.duckdb.run_record import recorded_run
from streamwright.core.jobs.duckdb.session import Session
from streamwright.core.jobs.duckdb.state_connections import open_job_state, open_run_store
from streamwright.core.jobs.duckdb.steps import message_kind
from streamwright.core.jobs.grammar import to_internal
from streamwright.core.jobs.inputs import InputError, declared_inputs, effective_config, secret_values
from streamwright.core.jobs.lease_levels import LeaseLevels, store_inputs
from streamwright.core.jobs.locking import applies_migrations, lock_plan, resolve_failed_job_policy, resolve_job_keys
from streamwright.core.jobs.log_labels import job_log_context
from streamwright.core.jobs.lookups import Lookups, has_lookups
from streamwright.core.jobs.lookups.passes import ItemBusyError, run_passes
from streamwright.core.jobs.lookups.work import translate_work
from streamwright.core.jobs.manifest import load_job, manifest_directory
from streamwright.core.jobs.payload import run_payload
from streamwright.core.jobs.plan import build_plan
from streamwright.core.jobs.refs import resolve
from streamwright.core.jobs.run_leases import RunLeases
from streamwright.core.jobs.run_logs import RunLog, opened
from streamwright.core.jobs.run_names import run_owner
from streamwright.core.jobs.runner import DEFAULT_MAX_MESSAGES, BrokerCall, Runner
from streamwright.core.jobs.schema import json_schema as generate_schema
from streamwright.core.jobs.types import BUSY_EXIT
from streamwright.core.net.policies import shared_limiters
from streamwright.core.runtime.logs import fields
from streamwright.core.runtime.logs.context import log_context, new_request_id
from streamwright.core.runtime.logs.sql import sql_values
from streamwright.core.runtime.redact import Redactor

__all__ = ["JobInvalidError", "RunResult", "duckdb_rules", "json_schema", "open_job_state", "redactor", "run_job",
           "validate_job", "validate_job_text"]

LOG = logging.getLogger("streamwright.duckdb")


class JobInvalidError(Exception):
    """The job has problems; `issues` lists them."""

    def __init__(self, issues):
        self.issues = issues
        super().__init__("the job has problems:\n  * " + "\n  * ".join(str(i) for i in issues))


def _providers(job):
    connections = job.get("connections") if isinstance(job, dict) else None
    return [c["provider"] for c in (connections or {}).values()
            if isinstance(c, dict) and isinstance(c.get("provider"), str)]


def duckdb_rules(job, allowed=None, entry_points=None):
    """The DuckDBRules for `job`: the adapters of its connections' providers (installed ones authorized first)."""
    adapters, _ = load_adapters(_providers(job), allowed=allowed, entry_points=entry_points)
    return DuckDBRules(adapters)


def json_schema(entry_points=None):
    """The DuckDBJob JSON schema, generated from the rule tables and every installed adapter's connection fields."""
    adapters, _ = load_adapters(discover_adapters(entry_points), entry_points=entry_points)
    return generate_schema(DuckDBRules(adapters, connectors=()))


def validate_job(job, overlays=(), config=None, strict=False, allowed=None):
    """Validates a DuckDBJob (a mapping or a path) without secret values; returns a JobReport."""
    return job_validation.validate_job(job, lambda found: duckdb_rules(found, allowed), overlays, config, strict)


def validate_job_text(text, overlays=(), config=None, strict=False, allowed=None):
    """validate_job() for YAML text."""
    return job_validation.validate_job_text(text, lambda found: duckdb_rules(found, allowed), overlays, config,
                                            strict)


def redactor(secrets):
    """A Redactor for the secret values, also in the form they take inside a quoted SQL literal."""
    redact = Redactor()
    for value in (secrets or {}).values():
        _mask(redact, value)
    return redact


def _mask(redact, value):
    if value is None or isinstance(value, bool) or value == "":
        return
    redact.add(value)


class _RedactFilter(logging.Filter):
    """Redacts secrets from this engine's log records (messages and tracebacks)."""

    def __init__(self, redact):
        super().__init__()
        self.redact = redact

    def filter(self, record):
        message = record.getMessage()
        redacted = self.redact(message)
        if redacted != message:
            record.msg, record.args = redacted, ()
        if record.exc_info and not record.exc_text:
            record.exc_text = logging.Formatter().formatException(record.exc_info)
        if record.exc_text:
            record.exc_text = self.redact(record.exc_text)
        return True


def _used(job, adapters):
    """The connections steps, outputs and the state store use, or a SQL names as a catalog: only these are set up."""
    return ({s["connection"] for s in job.get("steps") or () if s.get("connection")} | _writable(job)
            | catalogs_named(job, adapters))


def _writable(job):
    names = {o.get("connection") for o in job.get("outputs") or ()}
    state = (job.get("runtime") or {}).get("state") or {}
    if state.get("connection"):
        names.add(state["connection"])
    return names


def _load(job, overlays):
    """(the job as written, its folder)."""
    if isinstance(job, Mapping):
        return dict(job), None
    return load_job(job, overlays=overlays, written=True), manifest_directory(job)


def run_job(job, *, config=None, secrets=None, overlays=(), allowed_connectors=None, dry_run=False, environ=None,
            base_dir=None, resume_only=False, strict=False, state_lock_policy=None, state_lock_timeout=None,
            job_key=None, mode="once", interval=10.0, max_messages=DEFAULT_MAX_MESSAGES,
            apply_state_migrations=False, failed_job_policy=None, max_job_attempts=None, allow_lookup_exec=False,
            fan_out_concurrency=None, fan_out_on_failure=None, input_source=None, request_id=None, input_rows=None,
            log_row_values=True, run_id=None, run_logs=None):
    """
    Runs a DuckDBJob (a mapping or a path) once: unfinished batches are resumed first (`resume_only`: and nothing
    else). `config`/`secrets` are provided values (spec definitions apply; secrets also come from
    STREAMWRIGHT_SECRET_* in `environ`); `job_key` overrides runtime.state.job_key, `state_lock_policy` and
    `state_lock_timeout` its lock's policy and wait. `mode` (once, drain, available_now, follow; all but once need a
    consume step), `interval` (seconds, follow) and `max_messages` (per batch; 0: resume and relay only) are the
    Runner's. A pending state migration fails the run (MigrationsPendingError) unless `apply_state_migrations`
    (--apply-state-migrations) or runtime.state.apply_migrations: true apply it. `failed_job_policy` (retry, block)
    and `max_job_attempts` override runtime.state's: what the run does with a failed batch of its scope.
    spec.lookups fill the inputs not given explicitly (command and function lookups need `allow_lookup_exec`);
    runtime.fan_out runs the job once per item (`fan_out_concurrency`, `fan_out_on_failure` override it), and the
    result then has one `passes` entry per item. `input_source`: the input payload of a job with spec.input (a path,
    or "-" for stdin), read and checked before anything runs; or `input_rows`, the rows themselves. `request_id` names
    the run in every log line and its batches' metadata (default: a new one); `run_id` names it in file names
    ({run_id}; default: the request id). `log_row_values` False (serve): a step's `log:` logs its number of rows, not
    their values. `run_logs` (RunLogSettings; None: STREAMWRIGHT_LOG_DIR's; False: none): the run's own log file
    (jobs.run_logs). Raises JobInvalidError before anything runs (recorded as a failed run); returns a RunResult.
    """
    written, found_dir = _load(job, list(overlays))
    raw = translate_work(written)
    redact = Redactor()
    log_filter = _RedactFilter(redact)
    LOG.addFilter(log_filter)
    options = {"allowed_connectors": allowed_connectors, "dry_run": dry_run, "base_dir": base_dir or found_dir,
               "redact": redact, "resume_only": resume_only, "strict": strict, "state_lock_policy": state_lock_policy,
               "state_lock_timeout": state_lock_timeout, "job_key": job_key, "mode": mode, "interval": interval,
               "max_messages": max_messages, "apply_state_migrations": apply_state_migrations,
               "log_row_values": log_row_values, "failed_job_policy": failed_job_policy,
               "max_job_attempts": max_job_attempts, "run_id": run_id, "leases": None,
               "input_payload": run_payload(raw, input_source, needed=not resume_only, rows=input_rows)}
    request_id = request_id or new_request_id()
    owner = run_owner(request_id)                 # the run holds every pass's leases
    options["run_log"] = run_log = RunLog.for_job(raw, request_id, run_logs, environ, redact=redact, dry_run=dry_run)
    try:
        with log_context(request_id=request_id), sql_values(log_row_values), shared_limiters(), call_caches(), \
                recorded_run(raw, request_id, inputs=(config, secrets, environ, options["base_dir"]), redact=redact,
                             invalid=(JobInvalidError,), enabled=not dry_run, owner=owner, run_log=run_log) as run:
            options["leases"] = RunLeases(owner, redact=redact)
            if not has_lookups(raw) and not ((raw.get("runtime") or {}).get("state") or {}).get("lease"):
                secret_map = secret_values(raw, secrets, environ)
                for value in secret_map.values():
                    _mask(redact, value)
                with job_log_context(raw, config):
                    run.result = _run(raw, config=config, secret_map=secret_map, **options)
                    return run.result
            with job_log_context(raw, config):    # the run's own lines (its lookups, its items): the passes rebind
                run.result = _run_lookups(raw, config, secrets, environ, options, allow_exec=allow_lookup_exec,
                                          fan_out=(fan_out_concurrency, fan_out_on_failure), record=run,
                                          written=written)
            return run.result
    except (JobInvalidError, InputError):
        raise
    except Exception as exc:
        text = redact(str(exc))
        if text == str(exc):
            raise
        try:
            redacted = type(exc)(text)
        except Exception:
            redacted = RuntimeError(text)
        raise redacted from None                  # the unredacted error must not appear as the context
    finally:
        if options["leases"] is not None:
            options["leases"].close()
        if run_log is not None:                   # (recorded_run closed it, unless the run never got there)
            run_log.close()
        LOG.removeFilter(log_filter)


def _run_lookups(raw, config, secrets, environ, options, *, allow_exec, fan_out, record, written=None):
    """
    A run whose inputs come from spec.lookups, or that takes runtime.state.lease at its level (lease_levels): once, or
    once per runtime.fan_out item (a RunResult per pass). `record`: the recorded run (it records into the run's store);
    `written`: the job as written, validated first (its problems told where the manifest has them).
    """
    declared = declared_inputs(raw, "secrets")
    report = job_validation.validate_job(raw if written is None else written, lambda found: duckdb_rules(
        found, options["allowed_connectors"]), config=config, strict=options["strict"], base_dir=options["base_dir"])
    if report.run_problems:
        raise JobInvalidError(report.run_problems)
    if options["dry_run"]:                        # connects to nothing: the lookups do not run
        bound = {name for name, found in declared_inputs(raw, "secrets").items() if (found or {}).get("lookup")}
        dry, config = job_validation.dry_run_inputs(raw, config)
        secrets = {**dict.fromkeys(bound, "<lookup>"), **(secrets or {})}
        return _run(dry, config=config, secret_map=secret_values(raw, secrets, environ), **options)
    explicit = {**secrets_from_env(list(declared), environ), **(secrets or {})}
    lookups = Lookups(raw, config, explicit, allow_exec=allow_exec, enrol=lambda value: _mask(options["redact"], value),
                      base_dir=options["base_dir"], redact=options["redact"], row_values=options["log_row_values"])

    def run_one(label, pass_config, pass_secrets, resume_only=False):
        secret_map = secret_values(raw, pass_secrets, environ)
        for value in secret_map.values():
            _mask(options["redact"], value)
        with job_log_context(raw, pass_config):
            result = _run(raw, config=pass_config, secret_map=secret_map,
                          **dict(options, resume_only=options["resume_only"] or resume_only))
        return result.exit_code, result

    shared = sorted(name for name, c in (raw.get("connections") or {}).items()
                    if isinstance(c, dict) and c.get("provider") == "duckdb"
                    and c.get("path") not in (None, ":memory:"))
    serial = bool(shared) and max([int(fan_out[0] or 1), *(int(level["concurrency"]) for level in lookups.levels)]) > 1
    if lookups.levels and serial:
        LOG.warning("fan_out: the passes share the DuckDB database of connection(s) %s: they run one at a time",
                    ", ".join(shared))
    def resume(found, keys):                      # an unfinished job under a lease no pass touched
        code, result = run_one(None, found, keys, True)
        return code, result, result.error

    levels = LeaseLevels(raw, lookups, options["leases"], lambda: _run_store(raw, lookups, options), resume=resume,
                         policy=options["state_lock_policy"], timeout=options["state_lock_timeout"],
                         failed_job_policy=options["failed_job_policy"])
    record.store, outcomes = levels.store, []
    opened(options["run_log"], levels.store)
    try:
        with levels.hold((), outcomes):
            outcomes.extend(run_passes(lookups, run_one, concurrency=fan_out[0], on_failure=fan_out[1], serial=serial,
                                       leases=levels))
    except ItemBusyError as exc:
        LOG.warning("the run is busy: %s", exc, extra=fields(event="run_busy"))
        return RunResult(BUSY_EXIT, raw["name"], "", error=options["redact"](str(exc)), lease_held=True)
    result = outcomes[0].result if not lookups.levels else combine_passes(
        raw["name"], outcomes, lookups.levels, options["redact"], busy_stops=levels.policy != "prune")
    result.batches.extend(batch for found in levels.resumed if found.result for batch in found.result.batches)
    result.exit_code, result.error = levels.merged_exit(result.exit_code, result.error)
    result.lease_held = result.exit_code == BUSY_EXIT
    if record.store is None:                      # its history goes where its credentials (lookups) lead
        try:
            record.store = _run_store(raw, lookups, options)
        except Exception:  # its lookup failed, say: the record opens the store itself, or says why it cannot
            record.store = None
    return result


def _run_store(raw, lookups, options):
    """The run's own state store, opened with the run's inputs (lookups give too): None in memory or in DuckDB."""
    state = (raw.get("runtime") or {}).get("state") or {}
    node = [state.get("sqlite"), (raw.get("connections") or {}).get(state.get("connection") or "")]
    store = open_run_store(raw, store_inputs(lookups, node), options["base_dir"])
    if store is not None:
        store.prepare(migrate=applies_migrations(raw, options["apply_state_migrations"]))
    return store


def _broker_calls(job, rules):
    """(consumer, {output: publisher}): BrokerCalls of the consume step and the publish outputs, a broker per
    connection."""
    brokers = {}

    def call(item):
        name = item["connection"]
        adapter = rules.adapters[job["connections"][name]["provider"]]
        if name not in brokers:
            brokers[name] = adapter.open_broker(job["connections"][name])
        return BrokerCall(brokers[name], item.get("arguments") or {})

    connections = job["connections"]
    consumer = next((call(step) for step in job.get("steps") or ()
                     if message_kind(step, connections, rules.adapters) == "consume"), None)
    publishers = {output["name"]: call(output) for output in job.get("outputs") or ()
                  if message_kind(output, connections, rules.adapters) == "publish"}
    return consumer, publishers, list(brokers.values())


def _run(raw, *, config, secret_map, allowed_connectors, dry_run, base_dir, redact, resume_only, strict,
         state_lock_policy=None, state_lock_timeout=None, job_key=None, mode="once", interval=10.0,
         max_messages=DEFAULT_MAX_MESSAGES, apply_state_migrations=False, failed_job_policy=None,
         max_job_attempts=None, input_payload=None, log_row_values=True, run_id=None, leases=None, run_log=None):
    report = job_validation.validate_job(raw, lambda found: duckdb_rules(found, allowed_connectors), config=config,
                                         strict=strict, picks=False, base_dir=base_dir)     # the pass's own values
    if report.run_problems:
        raise JobInvalidError(report.run_problems)
    raw = to_internal(raw)                        # the engine reads the internal shape (jobs.grammar)
    values = effective_config(raw, config)
    job, missing = resolve(raw, values, secret_map)
    if missing:
        raise JobInvalidError(missing)
    rules = duckdb_rules(job, allowed_connectors)
    plan = build_plan(job, rules.dependencies_of)
    state = (job.get("runtime") or {}).get("state") or {}
    persistent = bool(state.get("connection") or state.get("sqlite"))
    lock = lock_plan(raw, job, values, policy=state_lock_policy, timeout=state_lock_timeout, persistent=persistent)
    failed_jobs = resolve_failed_job_policy(job, failed_job_policy, max_job_attempts)
    consumes = any(message_kind(step, job["connections"], rules.adapters) == "consume"
                   for step in job.get("steps") or ())
    if mode != "once" and not consumes and max_messages and not resume_only:
        raise InputError("--%s needs a job that consumes a broker (a step with method: consume): without one every "
                         "batch is new work and the run would not end" % mode.replace("_", "-"))
    if job_key is not None and not persistent:
        raise InputError("--job-key needs a persistent runtime.state (sqlite or connection): an in-memory store "
                         "forgets the key")
    if dry_run:
        return RunResult(0, job["name"], plan.describe())

    session = Session(job.get("runtime"), writable=_writable(job), base_dir=base_dir, macros=job.get("macros"))
    try:
        for name in sorted(_used(job, rules.adapters)):
            connection = job["connections"][name]
            adapter = rules.adapters.get(connection["provider"])
            if adapter is not None:
                adapter.configure(session, name, connection)
        store = open_job_state(job, session, rules.adapters, base_dir)
        store.prepare(migrate=applies_migrations(job, apply_state_migrations))
        opened(run_log, store)
        signatures = store.get_schema_signatures(job["name"])

        def prepare(inputs):
            """The executor of a batch, from its pinned config values (a lock input narrowed to its items)."""
            pinned = effective_config(raw, inputs["config"]) if inputs else values
            pinned_job, problems = resolve(raw, pinned, secret_map)
            if problems:
                raise JobInvalidError(problems)
            delivered.job = pinned_job
            return DuckDBExecutor(pinned_job, build_plan(pinned_job, rules.dependencies_of), session, rules.adapters,
                                  secrets=secret_map, allowed_connectors=allowed_connectors, base_dir=base_dir,
                                  previous_signatures=signatures, declared_connections=raw["connections"],
                                  config=pinned, apply_outputs=applier.calls, payload=input_payload, redact=redact,
                                  log_row_values=log_row_values, state=store)

        consumer, publishers, brokers = _broker_calls(job, rules)
        calls = apply_calls(job, raw["connections"], rules.apply_connectors)
        delivered = DeliveredResponses(session, job, rules.adapters, calls, redact, state=store)
        applier = Applier(calls, config=values, secrets=secret_map, redact=redact, log_row_values=log_row_values,
                          on_results=delivered.delivered if delivered.outputs else None)
        try:
            runner = Runner(job["name"], store, None, consumer, publishers, redact=redact,
                            lease_seconds=state.get("ttl_seconds", 300), engine_metadata={"engine": "duckdb"},
                            scope=lock.scope, lock=lock, prepare=prepare, failed_jobs=failed_jobs, applier=applier,
                            input_payload=input_payload, run_id=run_id, timezone=session.timezone, leases=leases,
                            job_keys=resolve_job_keys(job),
                            after_relay=delivered.relayed if delivered.outputs else None)
            code = runner.run(mode=mode, interval=interval, max_messages=0 if resume_only else max_messages,
                              job_key=job_key if job_key is not None else state.get("job_key"))
        finally:
            applier.close()
            for broker in brokers:
                if callable(getattr(broker, "close", None)):
                    broker.close()
        return pass_result(code, job["name"], plan, runner, store, applier=applier, adapters=rules.adapters,
                           delivered=delivered, redact=redact, own=runner.own if run_id else None)
    finally:
        session.close()
