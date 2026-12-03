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
`streamwright state runs`: the run history (sw_runs) - every run of a job, with the failures no batch holds; one run
(--run-id) also with where its log file is (sw_run_logs, --log-dir).
"""

import datetime
import json
import sys

from streamwright.core.cli.state_batches import (
    FAILURE,
    INVALID_INPUT,
    SUCCESS,
    first_line,
    read_store,
    state_store,
    write_table,
)

__all__ = ["cmd_runs"]

_COLUMNS = (("JOB", "job_name"), ("RUN_ID", "run_id"), ("STATUS", "status"), ("STARTED", "started_at"),
            ("DURATION", "duration_ms"), ("BATCHES", "batches"), ("PASSES", "passes"),
            ("UNBATCHED", "unbatched_failures"), ("ERROR", "error_message"))


def _cell(key, run):
    value = run[key]
    if key == "duration_ms":
        return "%.1fs" % (value / 1000.0)
    if key == "passes" and run["failed_passes"]:
        return "%d (%d failed)" % (value, run["failed_passes"])
    if key == "error_message":
        return first_line(value)
    return "-" if value in (None, "") else str(value)


def cmd_runs(args) -> int:
    """The runs (of one job), newest first: status, start, duration, batches, passes, the failures no batch holds."""
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    if args.run_id:
        return _one_run(store, args)
    since = datetime.datetime.now(datetime.UTC) - args.since if args.since is not None else None
    runs = read_store(store, lambda: store.list_runs(args.job, statuses=(args.status,) if args.status else (),
                                                     since=since, limit=args.limit))
    if runs is None:
        return FAILURE
    if args.json:
        sys.stdout.writelines(json.dumps(run, default=str, sort_keys=True) + "\n" for run in runs)
        return SUCCESS
    if not runs:
        sys.stdout.write("no runs%s in %s\n" % (" of %s" % args.job if args.job else "", store.target))
        return SUCCESS
    write_table([title for title, _ in _COLUMNS], [[_cell(key, run) for _, key in _COLUMNS] for run in runs])
    return SUCCESS


def _run_log(store, job, run_id):
    """Where the run's log file is (no blocks), or None (none, or a store without sw_run_logs yet)."""
    try:
        found = store.get_run_log(job, run_id)
    except Exception:                           # the store's own error: the run's history still shows
        return None
    return None if found is None else {key: value for key, value in found.items() if key != "blocks"}


def _one_run(store, args):
    """One run as JSON, with what failed in it and where its log is; a run without history (running, or it died)
    that has a log: the log."""
    def find():
        try:
            run = store.get_run(args.job, args.run_id)
            log = _run_log(store, run["job_name"] if run else args.job, args.run_id)
        except ValueError as exc:               # the run id is several jobs' (give --job)
            return None, exc
        if run is None and log is not None:
            sys.stderr.write("run %s has no history yet (it is running, or it died): its log\n" % args.run_id)
            return {"job_name": log.pop("job_name"), "run_id": log.pop("run_id"), "log": log}, None
        if log is not None:
            log = {key: value for key, value in log.items() if key not in ("job_name", "run_id")}
        return (None if run is None else dict(run, log=log)), None

    found = read_store(store, find)
    if found is None:
        return FAILURE
    run, several = found
    if several is not None:
        sys.stderr.write("%s\n" % several)
        return INVALID_INPUT
    if run is None:
        sys.stderr.write("no run %s%s in %s (see `streamwright state runs`)\n" % (
            args.run_id, " of %s" % args.job if args.job else "", store.target))
        return FAILURE
    sys.stdout.write(json.dumps(run, default=str, indent=2, sort_keys=True) + "\n")
    return SUCCESS
