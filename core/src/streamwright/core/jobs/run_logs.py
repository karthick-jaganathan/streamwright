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
A job run's log file (runtime.logs.run_file) and where it is, in the run's state store (sw_run_logs). An engine starts
it with the run (RunLog.start: the file takes the run's lines from then on; its first lines say when, the process id
and the command), records it once the run has its state store (opened: status writing, so a run that dies is found),
and closes it when the run ends, after its run history (close: its last lines give the exit code, Succeeded. or
Failed., when it finished and how long it took; then the final path, sizes and counts). A command that runs a job
(run_command) keeps its run's log open until it has said all it says of the run, and ends it with its own exit code.
An in-memory store records nothing. Nothing here fails the run.
"""

import contextlib
import contextvars
import logging
import os
import re
import shlex
import sys
import threading
import time
from types import MappingProxyType

from streamwright.core.config.inputs import InputError
from streamwright.core.jobs.check.rules import JOB_NAME_PATTERN
from streamwright.core.jobs.types import BUSY_EXIT
from streamwright.core.runtime.logs import fields
from streamwright.core.runtime.logs.context import log_context, new_request_id
from streamwright.core.runtime.logs.lines import utc_now
from streamwright.core.runtime.logs.redaction import mask_text, sensitive
from streamwright.core.runtime.logs.run_file import RunLogFile, RunLogSettings

__all__ = ["INTERRUPTED_EXIT", "RunCommand", "RunLog", "command_text", "exit_code_of", "opened", "run_command"]

LOG = logging.getLogger("streamwright.jobs.run_log")
INTERRUPTED_EXIT = 130                            # 128 + SIGINT: as a shell reports a command stopped by Ctrl-C
_ENDINGS = MappingProxyType({0: ("Succeeded.", "succeeded"), BUSY_EXIT: ("Busy.", "busy"),
                             INTERRUPTED_EXIT: ("Interrupted.", "interrupted")})
_COMMAND = contextvars.ContextVar("streamwright_run_command", default=None)


class RunLog:
    """One run's log file and its sw_run_logs row."""

    def __init__(self, log_file, job_name, run_id, *, persistent=True, redact=None, command=None):
        self.file, self.job_name, self.run_id = log_file, job_name, str(run_id)
        self.persistent, self._redact = persistent, redact
        self.command = command                    # the RunCommand that ends the log (None: the run does)
        self._lock = threading.Lock()
        self._started = self._finished = self._said = False
        self._entry = self._store = None

    @classmethod
    def start(cls, settings, job_name, run_id, *, persistent=True, redact=None):
        """
        The run's log with its file open (`settings`: RunLogSettings); None without settings. Started under a
        run_command, it names the command and the command ends it.
        """
        if settings is None:
            return None
        command = _COMMAND.get()
        found = cls(RunLogFile(settings, job_name, run_id, redact=redact).open(), job_name, run_id,
                    persistent=persistent, redact=redact, command=command)
        if command is not None:
            command.logs.append(found)
        if found.file.error is None:
            found._said = True                    # its last lines are said too (end)
            with log_context(request_id=found.run_id, job=job_name):
                found._first_lines()
        return found

    @classmethod
    def for_job(cls, raw, run_id, run_logs=None, environ=None, *, redact=None, dry_run=False):
        """
        The log of a run of the job `raw`. `run_logs`: RunLogSettings (--log-dir); None: STREAMWRIGHT_LOG_DIR in
        `environ` (default: the process's); False: none. None for a dry run, without a log directory, or for a job
        without a valid name (its validation says so).
        """
        name = raw.get("name")
        if dry_run or run_logs is False or not isinstance(name, str) or not re.match(JOB_NAME_PATTERN, name):
            return None
        settings = RunLogSettings.from_environ(os.environ if environ is None else environ) if run_logs is None \
            else run_logs
        runtime = raw.get("runtime")
        state = runtime.get("state") if isinstance(runtime, dict) else None
        return cls.start(settings, name, run_id, redact=redact,
                         persistent=isinstance(state, dict) and bool(state.get("sqlite") or state.get("connection")))

    def opened(self, store):
        """The run has its state store: records where the file is (once; status writing)."""
        if store is None or not self.persistent:
            return
        with self._lock:
            if self._started or self._entry is not None:
                return
            self._started = True
        self._record(store, self.file.entry())

    def close(self, store=None, exit_code=None):
        """
        The run ended with `exit_code` (None: unknown): closes the file (once; its last lines say how the run ended)
        and records its final fields in `store` (once); the fields. A log a command holds (run_command) stays open for
        the command's own lines: `store` is kept, and the command ends the log with its exit code (end).
        """
        if self.command is not None:
            self._store = store if store is not None else self._store
            return self._entry
        return self.end(exit_code, store)

    def end(self, exit_code, store=None):
        """Closes the file (once), its last lines giving `exit_code`, and records it in `store` or the kept one."""
        store = store if store is not None else self._store
        with self._lock:
            if self._entry is None:
                if self._said:
                    with log_context(request_id=self.run_id, job=self.job_name):
                        self._last_lines(exit_code)
                self._entry = self.file.close()
            record = store is not None and self.persistent and not self._finished
            self._finished = self._finished or record
        if record:
            self._record(store, self._entry)
        return self._entry

    def _first_lines(self):
        LOG.info("Starting at %s", time.ctime(self.file.started_at.timestamp()), extra=fields(event="run_start"))
        LOG.info("Process PID is %d", os.getpid(), extra=fields(event="run_start"))
        if self.command is not None:
            LOG.info("Running command %s", self.command.text, extra=fields(event="run_start"))
        LOG.info("the run's log: %s", self.file.base, extra=fields(event="run_log", path=self.file.base))

    def _last_lines(self, exit_code):
        finished, started = utc_now(), self.file.started_at
        if exit_code is not None:
            ending, status = _ENDINGS.get(exit_code, ("Failed.", "failed"))
            LOG.info("Exit code %d", exit_code, extra=fields(event="run_exit"))
            LOG.info("%s", ending, extra=fields(event="run_exit", status=status))
        LOG.info("Finished at %s", time.ctime(finished.timestamp()), extra=fields(event="run_exit"))
        seconds = max(0, int(finished.timestamp()) - int(started.timestamp()))      # as the two times above read
        LOG.info("Execution time was %d seconds (%s)", seconds, _clock(seconds), extra=fields(
            event="run_exit", duration_ms=round((finished - started).total_seconds() * 1000)))

    def _record(self, store, entry):
        try:
            store.record_run_log(self.job_name, self.run_id, entry)
        except Exception as exc:                  # the store's own error: a table it does not have yet, say
            text = str(exc).strip().split("\n", 1)[0]
            LOG.warning("where the run's log is was not recorded in its state store: %s",
                        self._redact(text) if self._redact is not None else text,
                        extra=fields(event="run_log_not_recorded"))


def opened(run_log, store):
    """RunLog.opened, for a run that has a log."""
    if run_log is not None:
        run_log.opened(store)


class RunCommand:
    """A command that runs a job (run_command): its command line (command_text), its run's request id, its run logs."""

    def __init__(self, text, request_id):
        self.text, self.request_id = text, request_id
        self.logs, self.exit_code = [], None


@contextlib.contextmanager
def run_command(argv=None, *, job=None):
    """
    The scope of a command that runs a job (`streamwright run JOB`; `argv`: its command line, default the process's):
    yields its RunCommand. Its run takes its `request_id` (run_job's request_id=), so every line the command logs in
    the scope is the run's (log_context; `job` names it); a run log started in the scope names the command and stays
    open until the scope ends, then ends with the command's `.exit_code` (set it; on an exception, exit_code_of's).
    """
    found = RunCommand(command_text(sys.argv if argv is None else argv), new_request_id())
    token = _COMMAND.set(found)
    try:
        with log_context(request_id=found.request_id, job=job):
            try:
                yield found
            except BaseException as exc:
                found.exit_code = exit_code_of(exc)
                raise
            finally:
                for run_log in found.logs:
                    run_log.end(found.exit_code)
    finally:
        _COMMAND.reset(token)


def exit_code_of(error):
    """The exit code of a command ended by `error`: 130 interrupted, SystemExit's own, 2 an input's, else 1."""
    if isinstance(error, KeyboardInterrupt):
        return INTERRUPTED_EXIT
    if isinstance(error, SystemExit):
        return error.code if isinstance(error.code, int) else int(error.code is not None)
    return 2 if isinstance(error, InputError) else 1


def command_text(argv):
    """
    A command line as a shell takes it: its program by name (python -m MODULE for a module), with the value of each
    NAME=VALUE argument whose NAME is a credential's (sensitive: --set api_key=...) and URL passwords masked.
    """
    words = [str(word) for word in argv]
    program = os.path.basename(words[0]) if words else "streamwright"
    spec = getattr(sys.modules.get("__main__"), "__spec__", None)
    if program == "__main__.py" and spec is not None:
        program = "python -m " + spec.name.removesuffix(".__main__")
    return mask_text(" ".join([program, *(shlex.quote(_masked(word)) for word in words[1:])]))


def _masked(word):
    name, equals, value = word.partition("=")
    if not equals:
        return word
    if name.startswith("-"):                      # --set=NAME=VALUE
        return name + "=" + _masked(value)
    return name + "=***" if sensitive(name) else word


def _clock(seconds):
    """A number of seconds as DD:HH:MM:SS."""
    minutes, second = divmod(seconds, 60)
    hours, minute = divmod(minutes, 60)
    days, hour = divmod(hours, 24)
    return "%02d:%02d:%02d:%02d" % (days, hour, minute, second)
