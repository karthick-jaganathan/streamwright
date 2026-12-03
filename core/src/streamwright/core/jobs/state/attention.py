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
What needs a person in a state database, as `streamwright state ack` and the console see it: each job and scope's
health from its newest batch (store_index), the items of those that need a person (batch_items) and of runs that
failed before they had a batch (run_items), and their acknowledgements (sw_job_acks: with_acks). Items are light
(kind, job, scope, the batch or run, since), so a list is filtered and counted before anything else is read. An
acknowledgement holds while the item's problem is the one acknowledged.

Health of a job and scope, from its newest batch:
  running   a batch in received, processing, committed or acked, and the job's lease is held
  held      rows whose outcome is unknown wait for `state resend` or `skip`; or a batch was interrupted (the next run
            resumes it)
  failed    the batch failed or was abandoned
  rejected  it completed with rows the destination rejected, let through
  ok        it completed (or was skipped)
"""

from types import MappingProxyType

from streamwright.core.jobs.locking import scope_token
from streamwright.core.jobs.state.acks import UNDER_WAY
from streamwright.core.jobs.state.leases import lease_ancestors

__all__ = ["ACK_GROUPS", "JOB_ACKS", "NEEDS", "ack_targets", "apply_acks", "batch_items", "health_of", "kind_of",
           "run_items", "store_index", "with_acks"]

NEEDS = ("failed", "held", "rejected")                       # the healths a job and scope needs a person in
JOB_ACKS = ("failed", "rejected", "run")                     # what `state ack --job` takes: held rows wait for a choice
# the kinds of item a person may acknowledge, and the group each counts in (interrupted batches count as held)
ACK_GROUPS = MappingProxyType({"failed": "failed", "held": "held", "interrupted": "held", "rejected": "rejected",
                               "run": "run"})


def health_of(status, live, unknown, rejected=0):
    """
    A job and scope's health: its newest batch's status, whether its lease is held, its rows in flight, its rejected
    rows let through (a batch completes with them: `ok` is every row applied, or rejected as a known error ignored).
    """
    if status in UNDER_WAY and live:
        return "running"
    if (unknown and not live) or status in UNDER_WAY:
        return "held"
    if status in ("failed", "abandoned"):
        return "failed"
    return "rejected" if rejected else "ok"


def kind_of(health, unknown_rows):
    """The item of a job and scope in a health of NEEDS: failed, rejected, held (rows in flight) or interrupted."""
    return {"failed": "failed", "rejected": "rejected"}.get(health) or ("held" if unknown_rows else "interrupted")


def store_index(store):
    """Every job and scope of a store, light: its newest batch, its health and what that needs (no limit)."""
    latest = store.latest_index()
    names = sorted({batch["job_name"] for batch in latest})
    unsettled, rejected = store.unsettled_events(names), store.rejected_rows(names)
    holders = {(lease["job_name"], lease["token"]): lease for lease in store.all_leases() if lease["held"]}
    index = []
    for batch in latest:
        key = (batch["job_name"], batch["scope"])
        held = sorted(batch_id for batch_id, rows in unsettled.get(key, {}).items() if rows.get("in_flight"))
        unknown = sum(unsettled[key][batch_id]["in_flight"] for batch_id in held)
        refused = rejected.get((batch["job_name"], batch["batch_id"]), 0)
        token = scope_token(batch.get("lease", batch["scope"]))           # held by its lease, or one above it
        lease = next((holders[(batch["job_name"], found)] for found in (token, *lease_ancestors(token))
                      if (batch["job_name"], found) in holders), None)
        index.append({"batch": batch, "health": health_of(batch["status"], lease is not None, unknown, refused),
                      "unknown": unknown, "rejected": refused, "held": held, "lease": lease})
    return index


def batch_items(index):
    """
    The light items of a store's index entries (store_index) that need a person: kind, job, scope, job_id (a held one
    names the batch whose rows are in flight), the newest batch's status, since; `entry` keeps the index entry.
    """
    items = []
    for entry in index:
        if entry["health"] not in NEEDS:
            continue
        batch, kind = entry["batch"], kind_of(entry["health"], entry["unknown"])
        held = entry["held"]
        job_id = (batch["batch_id"] if batch["batch_id"] in held else held[0]) if kind == "held" else batch["batch_id"]
        items.append({"kind": kind, "job": batch["job_name"], "scope": batch["scope"], "job_id": job_id,
                      "status": batch["status"], "since": batch.get("finished_at") or batch["created_at"],
                      "ack": None, "entry": entry})
    return items


def run_items(runs):
    """The items of each job's latest run that failed where no batch holds it: the next run tries again."""
    items = []
    for run in runs:
        if run["status"] != "failed" or not run["unbatched_failures"]:
            continue
        error = (run["error_message"] or "").split("\n", 1)[0]
        detail = ("%d failure(s) before a batch" % run["unbatched_failures"] if run["passes"] is not None
                  else "the run failed before a batch")
        items.append({"kind": "run", "job": run["job_name"], "run_id": run["run_id"], "since": run["finished_at"],
                      "detail": "%s: %s" % (detail, error) if error else detail, "ack": None})
    return items


def _target(item):
    return item.get("job_id") or item.get("run_id")


def ack_targets(items):
    """{job: [job ids and run ids]} of the items a person may acknowledge."""
    found = {}
    for item in items:
        if item["kind"] in ACK_GROUPS:
            found.setdefault(item["job"], []).append(_target(item))
    return found


def apply_acks(items, acks):
    """Sets each item's `ack` ({by, at, note}) from `acks` ({(job, target): row}) where it acknowledged this problem."""
    for item in items:
        found = acks.get((item.get("job"), _target(item)))
        if found is not None and found["kind"] == item["kind"]:
            item["ack"] = {"by": found["acked_by"], "at": found["acked_at"], "note": found["note"]}


def with_acks(store, items, pending=None):
    """Sets the light `items`' acknowledgements from the store's (none while a migration is pending: the table may be
    missing; `pending`: its pending migrations, when read already)."""
    targets = ack_targets(items)
    if targets and not (store.migrations().pending() if pending is None else pending):
        apply_acks(items, store.acks_of(targets))
