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
What acknowledging takes (sw_job_acks), for `streamwright state ack | unack` and the console's buttons alike: the batch
or run an id names and its problem now, and a job's items as the console lists them. An item is acknowledged only while
it needs a person (its problem is recorded); a job's acknowledgement takes its failed and rejected scopes and its
failed run, leaving held rows aside (their outcome is unknown: resend or skip each, or acknowledge it by its id).
"""

from dataclasses import dataclass

from streamwright.core.jobs.state import attention as needs
from streamwright.core.jobs.state.acks import MAX_NOTE

__all__ = ["AckRefusedError", "Named", "ack_job", "clean_note", "counted", "job_items", "named"]


class AckRefusedError(Exception):
    """An id that names no item, or several jobs' (`code`: not-found, several-jobs; `jobs`: theirs), a bad note."""

    def __init__(self, code, message, jobs=()):
        super().__init__(message)
        self.code, self.jobs = code, tuple(jobs)


@dataclass(frozen=True)
class Named:
    """The batch or run an id names: its job, what it is (batch, run), its status, its problem now (or None), scope."""
    job: str
    what: str
    status: str
    problem: str | None
    scope: str


def clean_note(note):
    """The note stripped (None when empty); AckRefusedError (bad-note) past MAX_NOTE characters or not text."""
    if note is not None and not isinstance(note, str):
        raise AckRefusedError("bad-note", "note: text")
    note = (note or "").strip() or None
    if note and len(note) > MAX_NOTE:
        raise AckRefusedError("bad-note", "note: at most %d characters (got %d)" % (MAX_NOTE, len(note)))
    return note


def named(store, target, job=None):
    """The Named of a batch's job id or a run's id (of `job`); AckRefusedError when it names none, or several jobs'."""
    batches = store.find_batches(job_name=job, batch_id=target, limit=2)
    if len(batches) > 1:
        jobs = sorted(batch["job_name"] for batch in batches)
        raise AckRefusedError("several-jobs", "job id %s is in several jobs (%s)" % (target, ", ".join(jobs)), jobs)
    if batches:
        batch = batches[0]
        return Named(batch["job_name"], "batch", batch["status"],
                     store.batch_problem(batch["job_name"], target, batch["status"]), batch["scope"])
    try:
        run = store.get_run(job, target)
    except ValueError as exc:                     # the run id is several jobs'
        raise AckRefusedError("several-jobs", str(exc)) from exc
    if run is not None:
        return Named(run["job_name"], "run", run["status"], "run" if run["status"] == "failed" else None, "")
    raise AckRefusedError("not-found", "no batch or run %s%s" % (target, " of %s" % job if job else ""))


def job_items(store, job):
    """What of the job needs a person now, as the console lists it (its scopes' newest batches, its latest run)."""
    items = needs.batch_items([entry for entry in needs.store_index(store) if entry["batch"]["job_name"] == job])
    items += needs.run_items([run for run in store.latest_runs() if run["job_name"] == job])
    needs.with_acks(store, items)
    return items


def counted(items):
    """`1 failed, 2 rejected`: the items by kind."""
    kinds = {}
    for item in items:
        kinds[item["kind"]] = kinds.get(item["kind"], 0) + 1
    return ", ".join("%d %s" % (count, kind) for kind, count in sorted(kinds.items()))


def ack_job(store, job, note, acked_by):
    """
    Acknowledges what a job's acknowledgement takes - its failed and rejected scopes, its failed run - not acknowledged
    yet: (those items, the items left: held and interrupted ones).
    """
    items = job_items(store, job)
    chosen = [item for item in items if item["kind"] in needs.JOB_ACKS and not item["ack"]]
    left = [item for item in items if item["kind"] not in needs.JOB_ACKS and not item["ack"]]
    if chosen:
        store.ack(job, [(item.get("job_id") or item["run_id"], item["kind"], item.get("scope") or "")
                        for item in chosen], note=note, acked_by=acked_by)
    return chosen, left
