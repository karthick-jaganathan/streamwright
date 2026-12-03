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
`streamwright run`: preparation, execution and reporting of a source run (RunCommand), and the run with its
metrics, summary and output handling (run). What the run is given is read by source_inputs; its state store is
source_store's.
"""

import datetime
import logging
import os

import yaml

from streamwright.core.cli.commands.source_inputs import (
    file_names,
    given_config,
    load_state,
    looked_up,
    provided_secrets,
    resolve_config_and_secrets,
    selection,
    written_source,
)
from streamwright.core.cli.commands.source_store import StoreError, open_source_store
from streamwright.core.cli.log_options import run_log_settings
from streamwright.core.config import loader
from streamwright.core.config.inputs import InputError
from streamwright.core.config.job_view import has_store
from streamwright.core.config.timezones import resolve_timezone, timezone_info
from streamwright.core.engine import sql
from streamwright.core.engine.runner import SourceRunner
from streamwright.core.jobs.lookups import LookupFailedError
from streamwright.core.jobs.run_logs import RunLog, run_command
from streamwright.core.jobs.state import LeaseHeldError
from streamwright.core.jobs.types import BUSY_EXIT
from streamwright.core.net.http import Redactor
from streamwright.core.net.policies import shared_limiters
from streamwright.core.outputs.output import open_output
from streamwright.core.runtime import components, logs
from streamwright.core.runtime.logs.context import new_request_id
from streamwright.core.validation import engine, schema

LOG = logging.getLogger("streamwright.source")


class RunCommand:
    def __init__(self, args, fail):
        self.args = args
        self.fail = fail
        self.started = None                        # when the run started, and the source's time zone: dates in
        self.timezone = None                       # file read paths
        self.layout = self.base_dir = None         # the source's files and folder (relative paths of runtime.state)
        self.run_id = getattr(args, "request_id", None) or new_request_id()    # in its log lines and run history
        self.created_at = datetime.datetime.now(datetime.UTC)                  # its start, in its run history
        self.run_log = None                        # its own log file (--log-dir), a job run's (jobs.run_logs)

    def prepare(self):
        """Validate and compile once before any output is opened or request is made."""
        try:
            layout = self.layout = loader.find_source(self.args.source)
        except loader.SourceFilesError as exc:
            self.fail("%s", exc)
            return None
        self.base_dir = os.path.dirname(os.path.abspath(layout.source_file))
        name = layout.stream_of(self.args.source)
        if os.path.isfile(self.args.source) and name is not None:
            self.fail("%s is a stream of the source folder %s; run the folder: streamwright run %s --stream %s",
                      self.args.source, layout.folder, layout.folder, name)
            return None
        issues = engine.validate_source(layout, kind=schema.KIND,
                                        allowed_connectors=self.args.allowed_connectors)
        for issue in issues:
            if issue.severity == engine.ERROR:
                self.fail("%s", issue)
            else:
                LOG.warning("%s", issue)
        if any(issue.severity == engine.ERROR for issue in issues):
            self.fail("%s is not a valid source; fix the errors above (streamwright validate %s)",
                      self.args.source, self.args.source)
            return None
        source = loader.load_source(layout)
        if source.get("kind") != schema.KIND:
            self.fail("%s is not a `kind: source` file", self.args.source)
            return None
        plan = sql.plan_source(source)
        problems = components.check_source(source, self.args.allowed_connectors) + plan.messages()
        if problems:
            raise InputError("; ".join(problems))
        return source, plan

    def execute(self, source, config, secrets, *, state, output, today, redact, metrics, selected, plan):
        """Execute the already compiled plan; output commit is owned by the caller."""
        with shared_limiters():                     # rate limits with the same shared_by: one limiter for the run
            runner = SourceRunner(source, config, secrets, state=state, output=output, today=today, redact=redact,
                                  allowed_connectors=self.args.allowed_connectors, metrics=metrics, plan=plan,
                                  run_ts=self.started, timezone=self.timezone)
            runner.run(selected)

    def report(self, output):
        """Report completed output metadata, preserving the run's original error on failure."""
        try:
            return list(output.summary())
        except Exception as exc:
            LOG.warning("could not summarize the output: %s", exc)
            return []


def _discard(output):
    """Throws away a failed run's output; a failure here must not hide the run's own error."""
    try:
        output.close(failed=True)
    except Exception as exc:
        LOG.warning("could not discard the output: %s", exc)


def run(args, logging_setup=None):
    """
    streamwright run, as a job's run goes (jobs.run_logs.run_command): its lines carry its request id, its id in the
    state store's run history, and with --log-dir (or $STREAMWRIGHT_LOG_DIR) it has a log file of its own, whose first
    lines say when it started, its process id and the command, and whose last its exit code, Succeeded. or Failed.,
    when it finished and how long it took (the console shows it, with runtime.state). The exit code.
    """
    args.written = written_source(args.source)    # its name names the run's log file
    with run_command() as command:
        args.request_id = command.request_id
        command.exit_code = _summarized(args, logging_setup)
    return command.exit_code


def _summarized(args, logging_setup):
    """
    Whatever the outcome, a run that started logs its end (RunMetrics.finish), and --summary FILE is written, with the
    error of a failed or interrupted run: the errors _run reports (_failed) - not log lines, which the loggers' levels
    and handlers can drop - redacted and cut as log lines are. `logging_setup`: the command's logs.LogSetup, which gets
    the run's Redactor and the network loggers of the source's connector.
    """
    problem = logs.summary_problem(getattr(args, "summary", None))
    if problem:
        LOG.error("%s", problem)
        return 2
    redact = Redactor()
    if logging_setup is not None:  # every log line from now on, as the secrets become known
        logging_setup.redact = redact
    metrics = logs.RunMetrics()
    errors = []  # the run's errors (_failed), for the summary
    code = None
    try:
        code = _run(args, metrics, redact, logging_setup, errors)
    except BaseException as exc:
        if metrics.status is None:  # it stopped before the run did
            metrics.status = "failed" if isinstance(exc, Exception) else "interrupted"
            if isinstance(exc, Exception):
                errors.append("%s: %s" % (type(exc).__name__, exc))
        raise
    finally:
        if getattr(args, "summary", None):
            shown = logging_setup.message if logging_setup is not None else \
                (lambda text: logs.mask_text(redact(text)))
            messages = []
            for error in errors:
                message = shown(redact(error))
                if message not in messages:
                    messages.append(message)
            metrics.error = "; ".join(messages) or None
            try:
                if args.summary == logs.LOG_SUMMARY:  # a bare --summary: a log line (stdout carries the records)
                    logs.log_summary(LOG, metrics.summary())
                else:
                    logs.write_summary(args.summary, metrics.summary())
            except (OSError, TypeError, ValueError) as exc:
                LOG.error("could not write the summary %s: %s", args.summary, exc)
                code = 1 if code == 0 else code
    return code


def _failed(errors, message, *args):
    """Logs an error of `streamwright run` and keeps it in `errors`, for the run summary."""
    LOG.error(message, *args)
    errors.append(message % args if args else message)


def _execute(command, args, run_inputs, *, state, output, metrics, errors, store=None):
    """
    Runs the prepared command into `output`; the exit code. Every failure is reported (redacted). With a state store
    (runtime.state) the run takes its lease (busy: exit 75), starts from its bookmarks unless --state FILE gives them,
    saves its own once the output is closed, and ends in the store's run history.
    """
    source, config, secrets, today, redact, selected, plan = run_inputs
    closing, outcome = False, "failed"
    try:
        if store is not None:
            state = store.begin((state or {}) if args.state else None)
        if state is None and args.state is None:  # duckdb and ducklake keep the state in the warehouse too
            state = output.initial_state()
        command.execute(source, config, secrets, state=state, output=output, today=today, redact=redact,
                        metrics=metrics, selected=selected, plan=plan)
        if store is not None:
            store.fence()   # another run took the scope over: nothing is written
        closing = True  # closing writes the files or loads the data, and can fail too
        output.close()
        metrics.outputs = command.report(output)
        if store is not None:
            _save_bookmarks(store, metrics.state if metrics.state is not None else state, metrics.outputs)
        metrics.finish("ok")
        outcome = "succeeded"
        return 0
    except LeaseHeldError as exc:
        _discard(output)
        _failed(errors, "the run is busy: %s", redact(exc))
        metrics.finish("failed")
        outcome = "busy"
        return BUSY_EXIT
    except KeyboardInterrupt:
        _abandon(output, closing, command, metrics)
        _failed(errors, "interrupted")
        metrics.finish("interrupted")
        return 130
    except Exception as exc:  # report every failure (redacted) instead of a traceback with secrets
        _abandon(output, closing, command, metrics)
        _failed(errors, "%s", redact(exc))
        LOG.debug("details", exc_info=True)
        metrics.finish("failed")
        return 1
    except BaseException:
        _abandon(output, closing, command, metrics)
        metrics.finish("interrupted")
        raise
    finally:
        if store is not None:
            store.end(outcome, "; ".join(errors) or None)


def _save_bookmarks(store, state, outputs):
    try:
        store.commit(state, outputs)
    except Exception as exc:
        raise RuntimeError("the output is written, but its bookmarks are not saved in %s: the next run starts from "
                           "the earlier ones (%s)" % (store.target, exc)) from None


def _abandon(output, closing, command, metrics):
    """A run that failed: its output is discarded unless it was being closed; what it wrote is reported."""
    if not closing:
        _discard(output)
    metrics.outputs = command.report(output)


def _run(args, metrics, redact, logging_setup, errors):
    command = RunCommand(args, lambda message, *values: _failed(errors, message, *values))
    settings, written = run_log_settings(args), getattr(args, "written", None) or {}
    command.run_log = RunLog.for_job(written, command.run_id, settings or False, redact=redact)
    if settings is not None and command.run_log is None and isinstance(written.get("name"), str):
        LOG.warning("the run has no log file of its own: its name %r is not a job's (lowercase letters, digits and _, "
                    "starting with a letter)", written["name"])
    try:
        prepared = command.prepare()
    except (InputError, ValueError, yaml.YAMLError, OSError) as exc:
        _failed(errors, "%s", exc)
        prepared = None
    if prepared is None:
        _record_unstarted(command, None, redact, errors)
        return 2
    source, plan = prepared
    store = None
    try:
        metrics.source = source.get("name")
        spec = source.get("spec") or {}
        provided_config, selected = selection(args, source)
        given_secrets = provided_secrets(args, spec, redact)
        provided_config, given_secrets = looked_up(args, source, provided_config, given_secrets,
                                                   base_dir=command.base_dir, redact=redact)
        started = command.started = datetime.datetime.now(datetime.UTC)
        command.timezone = resolve_timezone(source.get("timezone"), spec.get("config"), provided_config)
        today = started.astimezone(timezone_info(command.timezone)).date()
        config, secrets = resolve_config_and_secrets(spec, provided_config, given_secrets, today)
        for value in secrets.values():
            redact.add(value)
        names = file_names(args, source, plan, selected, {
            "source": source["name"], "today": today, "config": config,
            "timestamp": started.strftime("%Y%m%dT%H%M%SZ")})
        state = load_state(args.state)
        store = open_source_store(source, config, secrets, base_dir=command.base_dir, run_id=command.run_id,
                                  migrate=getattr(args, "apply_state_migrations", False), redact=redact,
                                  run_log=command.run_log, started_at=command.created_at)
        output = open_output(args.output, source=source, file_names=names)
    except (InputError, ValueError, yaml.YAMLError, OSError, LookupFailedError, StoreError) as exc:
        _failed(errors, "%s", redact(exc))
        _stopped(command, store, source, redact, errors, reopen=not isinstance(exc, StoreError))
        return 1 if isinstance(exc, (LookupFailedError, StoreError)) else 2
    except Exception as exc:              # anything else (a function lookup's own error): redacted, and recorded
        _failed(errors, "%s: %s", type(exc).__name__, redact(exc))
        LOG.debug("details", exc_info=True)
        _stopped(command, store, source, redact, errors)
        return 1
    except BaseException:
        if store is not None:
            store.end("failed", "interrupted")
        raise
    return _execute(command, args, (source, config, secrets, today, redact, selected, plan), state=state, output=output,
                    metrics=metrics, errors=errors, store=store)


def _stopped(command, store, source, redact, errors, *, reopen=True):
    """A run that stopped before it started: its open store ends it, else a store that exists records it."""
    if store is not None:
        store.end("failed", "; ".join(errors))
    elif reopen:
        _record_unstarted(command, source, redact, errors)


def _record_unstarted(command, source, redact, errors):
    """
    A run that stopped before it started (a source that is not valid, a lookup, its inputs or output) is in its state
    store's run history when that store exists, opened with the values given (no lookup runs again).
    """
    args = command.args
    try:
        source = source if source is not None else loader.load_source(command.layout) if command.layout else None
        if source is None or not has_store(source):
            return
        secrets = provided_secrets(args, source.get("spec") or {}, redact)
        store = open_source_store(source, given_config(args, source), secrets, base_dir=command.base_dir,
                                  run_id=command.run_id, redact=redact, unstarted=True, run_log=command.run_log,
                                  started_at=command.created_at)
    except Exception as exc:  # the store's or the source's own problem: the run's errors are logged already
        LOG.warning("the run is not in the source's run history: %s", redact(str(exc).strip().split("\n", 1)[0]))
        return
    if store is not None:
        store.end("failed", "; ".join(errors) or None)
