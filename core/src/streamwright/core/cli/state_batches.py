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
The batches of `streamwright state` (list, show, retry, abandon, resend, skip, leases, purge): read from the state
database alone - every job's batches, each batch's outbox rows (an apply output's rows with their outcome) - and
settled under the batch's lock tokens.
"""

import datetime
import json
import sys
from types import MappingProxyType

from streamwright.core.jobs.locking import batch_tokens
from streamwright.core.jobs.runner import owner_id
from streamwright.core.jobs.state.protocol import StateError
from streamwright.core.jobs.state.url import open_url

__all__ = ["batch_details", "change_store", "cmd_change", "cmd_forget_key", "cmd_keys", "cmd_leases", "cmd_list",
           "cmd_purge", "cmd_show", "first_line", "outbox_summary", "public", "read_store", "state_store",
           "write_table"]

SUCCESS = 0
FAILURE = 1
INVALID_INPUT = 2
_LEASE_SECONDS = 60
_PUBLIC_KEYS = MappingProxyType({"batch_id": "job_id", "batch_sequence": "sequence"})   # store keys -> output


def public(record):
    """A store record with the state tables' names: job_id and sequence (the Python API says batch_id)."""
    return {_PUBLIC_KEYS.get(key, key): value for key, value in record.items()}


def batch_details(store, job_name, batch):
    """One batch as `streamwright state show` shows it: its record, pinned manifest, output receipts and outbox rows."""
    manifest = dict(batch["manifest"])
    if manifest.get("messages"):
        manifest["messages"] = "%d message(s)" % len(manifest["messages"])
    return dict(public(batch), manifest=manifest,
                receipts={name: public(receipt)
                          for name, receipt in store.get_receipts(job_name, batch["batch_id"]).items()},
                outbox=[public(row) for row in store.list_events(job_name, batch["batch_id"])])


def outbox_summary(counts):
    """A batch's outbox rows by status, for a listing: `2 applied, 2 failed` (`-`: none)."""
    return ", ".join("%d %s" % (count, status) for status, count in sorted((counts or {}).items())) or "-"


# * -------
# * batches
# * -------

def state_store(args):
    """The state database the arguments name, as it is (never created, never migrated); None after an error."""
    try:
        return open_url(args.url, schema=args.schema, existing=True)
    except (ValueError, ImportError) as exc:
        sys.stderr.write("streamwright state: %s\n" % exc)
        return None


def read_store(store, work):
    """`work()`, the database's own error (no such table, connection refused) said in one line."""
    try:
        return work()
    except Exception as exc:  # the driver's error: its type varies with the database
        sys.stderr.write("streamwright state: cannot read the state tables in %s: %s (run `streamwright state "
                         "check` to see their migrations)\n" % (store.target, str(exc).split("\n", 1)[0]))
        return None


def change_store(store, action, work):
    """
    (True, `work()`) for a change of the state tables, once no migration is pending (it never changes tables a migration
    is pending on); (False, None) after its refusal (StateError: not failed, held by a run, migrations pending, ...) or
    the database's own error, either said in one line.
    """
    try:
        store.prepare(migrate=False)
        return True, work()
    except StateError as exc:
        sys.stderr.write("streamwright state %s: %s\n" % (action, exc))
    except Exception as exc:  # the driver's error: its type varies with the database
        sys.stderr.write("streamwright state %s: cannot change the state tables in %s: %s (run `streamwright state "
                         "check` to see their migrations)\n" % (action, store.target, str(exc).split("\n", 1)[0]))
    return False, None


def _locked(store, job_name, tokens, work):
    """`work(lease)` under the job's lease of `tokens`."""
    lease = store.acquire_lease(job_name, owner_id(), _LEASE_SECONDS, tokens=tokens)
    try:
        return work(lease)
    finally:
        store.release_lease(lease)


def first_line(text, limit=80):
    line = (text or "").strip().split("\n", 1)[0]
    return line if len(line) <= limit else line[:limit - 3] + "..."


def cmd_list(args) -> int:
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    batches = read_store(store, lambda: store.find_batches(job_name=args.job, scope=args.scope, status=args.status,
                                                      request_id=args.request_id, limit=args.limit))
    outbox = read_store(store, lambda: _outbox_counts(store, batches or []))
    if batches is None or outbox is None:
        return FAILURE
    rows = [_listed(batch, outbox.get((batch["job_name"], batch["batch_id"]), {})) for batch in batches]
    if args.json:
        sys.stdout.writelines(json.dumps(row, default=str, sort_keys=True) + "\n" for row in rows)
        return SUCCESS
    if not rows:
        sys.stdout.write("no batches in %s\n" % store.target)
        return SUCCESS
    columns = [("JOB", "job"), ("JOB_ID", "job_id"), ("STATUS", "status"), ("ATTEMPTS", "attempts"), ("SCOPE", "scope"),
               ("REQUEST_ID", "request_id"), ("UPDATED", "updated_at"), ("WRITTEN", "rows_written"),
               ("OUTBOX", "outbox"), ("ERROR", "error")]
    write_table([title for title, _ in columns], [[_cell(key, row[key]) for _, key in columns] for row in rows])
    return SUCCESS


def write_table(titles, cells):
    """Writes the rows of cells (text) under their titles, each column as wide as its widest cell."""
    widths = [max(len(title), *(len(line[index]) for line in cells)) for index, title in enumerate(titles)]
    for line in [titles, *cells]:
        sys.stdout.write("  ".join(text.ljust(width) for text, width in zip(line, widths, strict=True)).rstrip() + "\n")


def _outbox_counts(store, batches):
    """{(job, job id): {status: rows}} of the batches' outbox rows, one query per job."""
    by_job: dict[str, list[str]] = {}
    for batch in batches:
        by_job.setdefault(batch["job_name"], []).append(batch["batch_id"])
    return {(job, batch_id): counts for job, ids in by_job.items()
            for batch_id, counts in store.count_events(job, ids).items()}


def _cell(key, value):
    if key == "outbox":
        return outbox_summary(value)
    if key == "error":
        return first_line(value)
    return "-" if value in (None, "") else str(value)


def _listed(batch, outbox):
    """A batch as `state list` lists it: `rows_written` counts table and file rows (receipts); apply rows and events
    are in `outbox`, by status (applied, failed, in_flight, pending, ...)."""
    return {"job": batch["job_name"], "job_id": batch["batch_id"], "status": batch["status"],
            "sequence": batch["batch_sequence"], "attempts": batch["attempts"], "scope": batch["scope"],
            "request_id": (batch.get("engine_metadata") or {}).get("request_id"), "updated_at": batch["updated_at"],
            "rows_written": batch["rows_written"], "outbox": outbox, "error": batch["error"]}


def _one_batch(store, args):
    """(the batch the job id names, None) or (None, exit code) after saying why."""
    batches = read_store(store, lambda: store.find_batches(job_name=args.job, batch_id=args.job_id, limit=2))
    if batches is None:
        return None, FAILURE
    if not batches:
        sys.stderr.write("no batch %s in %s (see `streamwright state list`)\n" % (args.job_id, store.target))
        return None, FAILURE
    if len(batches) > 1:
        sys.stderr.write("job id %s is in several jobs (%s): give --job\n" % (
            args.job_id, ", ".join(sorted(batch["job_name"] for batch in batches))))
        return None, INVALID_INPUT
    return batches[0], None


def cmd_show(args) -> int:
    if bool(args.job_id) == bool(args.request_id):
        sys.stderr.write("streamwright state show: give a JOB_ID or --request-id (one of them)\n")
        return INVALID_INPUT
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    if args.job_id:
        batch, code = _one_batch(store, args)
        batches = [batch] if batch is not None else None
    else:
        batches = read_store(store, lambda: store.find_batches(job_name=args.job, request_id=args.request_id,
                                                          limit=1000))
        code = FAILURE if batches is None else None
        if batches == []:
            sys.stderr.write("no batch of request %s in %s (see `streamwright state list`)\n" % (
                args.request_id, store.target))
            code = FAILURE
    if code is not None:
        return code
    shown = read_store(store, lambda: [dict(batch_details(store, batch["job_name"], batch), job=batch["job_name"])
                                  for batch in reversed(batches)])     # a run's batches, oldest first
    if shown is None:
        return FAILURE
    sys.stdout.write(json.dumps(shown[0] if args.job_id else shown, indent=2, default=str, sort_keys=True) + "\n")
    return SUCCESS


def cmd_change(args) -> int:
    """retry, abandon, resend or skip one batch, under its lock tokens (refused while a run of its scope holds them)."""
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    batch, code = _one_batch(store, args)
    if batch is None:
        return code
    action = args.state_action
    done, said = change_store(store, action, lambda: _locked(
        store, batch["job_name"], batch_tokens(batch),
        lambda lease: _settle(store, lease, batch, action, getattr(args, "output", None))))
    if not done:
        return FAILURE
    sys.stdout.write(said + "\n")
    return SUCCESS


def _settle(store, lease, batch, action, output):
    batch_id = batch["batch_id"]
    if action in ("resend", "skip"):
        count = store.settle_in_flight_events(lease, batch_id, output, resend=action == "resend")
        return "%s: %d held row(s) %s" % (batch_id, count, "will be sent again at the job's next run"
                                          if action == "resend" else "marked failed (UNKNOWN_OUTCOME)")
    if action == "retry":
        resumed = store.retry_batch(lease, batch_id)
        return "%s resumes from %s at the job's next run (attempt %d)" % (batch_id, resumed,
                                                                         batch.get("attempts", 1) + 1)
    store.record_batch(lease, batch_id, "abandoned", batch["manifest"])
    return "%s abandoned" % batch_id


def cmd_forget_key(args) -> int:
    """forget-key: a job key's finished batches stop holding it back, under their scope's lock tokens."""
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    scope = args.scope or ""
    found = read_store(store, lambda: [store.find_batch_by_job_key(args.job, args.key, scope)])
    if found is None:
        return FAILURE
    batch = found[0]
    if batch is None:
        sys.stderr.write("no batch of job %s%s has job key %r (see `streamwright state list`)\n" % (
            args.job, " in scope %r" % scope if scope else "", args.key))
        return FAILURE
    done, forgotten = change_store(store, "forget-key", lambda: _locked(
        store, args.job, batch_tokens(batch), lambda lease: store.forget_job_key(lease, args.key, scope)))
    if not done:
        return FAILURE
    sys.stdout.write("%s: job key %r forgotten; the job's next run with it runs again\n" % (
        ", ".join(forgotten), args.key))
    return SUCCESS


def cmd_keys(args) -> int:
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    keys = read_store(store, lambda: store.list_job_keys(args.job, scope=args.scope, limit=args.limit))
    if keys is None:
        return FAILURE
    if args.json:
        sys.stdout.write(json.dumps(keys, indent=2, default=str) + "\n")
        return SUCCESS
    for key in keys:
        sys.stdout.write("%-40s %-5s %-32s %-36s kept until %s\n" % (
            key["job_key"], key["status"], key["batch_id"], key["scope"] or "<job>", key["keep_until"] or "-"))
    if not keys:
        sys.stdout.write("no job key of %s%s\n" % (args.job, " in scope %r" % args.scope if args.scope else ""))
    return SUCCESS


def cmd_leases(args) -> int:
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    leases = read_store(store, lambda: store.list_leases(args.job))
    if leases is None:
        return FAILURE
    if args.json:
        sys.stdout.write(json.dumps(leases, indent=2, default=str) + "\n")
        return SUCCESS
    for lease in leases:                         # a row lives while it is held: an expired one's run died
        sys.stdout.write("%-48s %-7s epoch=%-4s owner=%s until=%s\n" % (
            lease["token"] or "<job>", "held" if lease["held"] else "expired", lease["epoch"], lease["owner_id"],
            lease["expires_at"] or "-"))
    if not leases:
        sys.stdout.write("no lease of %s is held\n" % args.job)
    return SUCCESS


def cmd_purge(args) -> int:
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    age = args.older_than if args.older_than is not None else datetime.timedelta(days=30)
    cutoff = datetime.datetime.now(datetime.UTC) - age
    done, purged = change_store(store, "purge", lambda: store.purge_batches(args.job, cutoff, scope=args.scope))
    if not done:
        return FAILURE
    if args.scope is not None:
        sys.stdout.write("purged %d batch(es) of %s\n" % (purged, args.job))
        return SUCCESS
    found = [change_store(store, "purge", purge) for purge in (
        lambda: store.cache_purge(args.job, cutoff), lambda: store.purge_runs(args.job, cutoff),
        lambda: store.purge_job_keys(args.job), lambda: store.purge_leases(args.job, cutoff))]
    also = [text % count for text, (_, count) in zip(("%d cached answer(s)", "%d run(s)", "%d job key(s) past "
                                                      "keep_job_keys", "%d expired lease row(s)"), found, strict=True)
            if count]
    sys.stdout.write("purged %d batch(es)%s of %s\n" % (purged, "".join(" and " + text for text in also), args.job))
    return SUCCESS if all(done for done, _ in found) else FAILURE
