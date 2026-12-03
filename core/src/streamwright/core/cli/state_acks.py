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
`streamwright state ack | unack | acks`: acknowledge what needs a person - a failed, held, interrupted or rejected
batch, or a failed run - so the console lists it under Acknowledged instead of Needs attention (sw_job_acks). Nothing
else changes: the batch or run keeps its status, its job key and its retries.
"""

import json
import sys

from streamwright.core.cli.state_batches import (
    FAILURE,
    INVALID_INPUT,
    SUCCESS,
    change_store,
    first_line,
    read_store,
    state_store,
    write_table,
)
from streamwright.core.jobs.state import acknowledge
from streamwright.core.runtime.whoami import whoami

__all__ = ["cmd_ack", "cmd_acks", "cmd_unack"]

_COLUMNS = (("JOB", "job_name"), ("TARGET", "target"), ("KIND", "kind"), ("SCOPE", "scope"), ("BY", "acked_by"),
            ("AT", "acked_at"), ("NOTE", "note"))


def _lookup(store, args):
    try:
        return acknowledge.named(store, args.target, args.job)
    except acknowledge.AckRefusedError as exc:            # said by _named, not as a database error
        return exc


def _named(store, args):
    """(the acknowledge.Named item the id names, None) or (None, exit code) after saying why."""
    found = read_store(store, lambda: _lookup(store, args))
    if found is None:
        return None, FAILURE
    if isinstance(found, acknowledge.AckRefusedError) and found.code == "several-jobs":
        sys.stderr.write("%s%s\n" % (found, ": give --job" if found.jobs else ""))
        return None, INVALID_INPUT
    if isinstance(found, acknowledge.AckRefusedError):
        sys.stderr.write("no batch or run %s%s in %s (see `streamwright state list` and `state runs`)\n" % (
            args.target, " of %s" % args.job if args.job else "", store.target))
        return None, FAILURE
    return found, None


def _ack_job(store, job, note):
    """Acknowledges what `state ack --job` takes of the job: its failed and rejected scopes, its failed run."""
    chosen, left = acknowledge.ack_job(store, job, note, whoami())
    also = "; left: %s (resend or skip each, or ack it by its job id)" % acknowledge.counted(left) if left else ""
    if not chosen:
        return "nothing of %s needs acknowledging%s" % (job, also)
    return "acknowledged %d item(s) of %s (%s): the console lists them under Acknowledged%s" % (
        len(chosen), job, acknowledge.counted(chosen), also)


def _note(args):
    """(the note, None) or (None, exit code) after saying why."""
    if not args.target and not args.job:
        sys.stderr.write("streamwright state ack: give a JOB_ID or RUN_ID, or --job NAME (every item of the job that "
                         "needs attention, held ones aside)\n")
        return None, INVALID_INPUT
    try:
        return acknowledge.clean_note(args.note), None
    except acknowledge.AckRefusedError as exc:
        sys.stderr.write("streamwright state ack: --%s\n" % exc)
        return None, INVALID_INPUT


def cmd_ack(args) -> int:
    """ack: one item (a batch's job id or a run's id), or with --job alone every item of the job, held ones aside."""
    note, code = _note(args)
    store = state_store(args) if code is None else None
    if store is None:
        return code or INVALID_INPUT
    if not args.target:
        done, said = change_store(store, "ack", lambda: _ack_job(store, args.job, note))
        if done:
            sys.stdout.write(said + "\n")
        return SUCCESS if done else FAILURE
    item, code = _named(store, args)
    if item is None:
        return code
    if item.problem is None:
        sys.stderr.write("streamwright state ack: %s %s is %s: nothing needs a person\n" % (
            item.what, args.target, item.status))
        return FAILURE
    done, new = change_store(store, "ack", lambda: store.ack(item.job, [(args.target, item.problem, item.scope)],
                                                               note=note, acked_by=whoami()))
    if not done:
        return FAILURE
    sys.stdout.write("%s %s acknowledged%s (%s): the console lists it under Acknowledged\n" % (
        item.what, args.target, "" if new else " again", item.problem))
    return SUCCESS


def cmd_unack(args) -> int:
    """unack: one item's acknowledgement, or with --job alone every acknowledgement of the job."""
    if not args.target and not args.job:
        sys.stderr.write("streamwright state unack: give a JOB_ID or RUN_ID, or --job NAME (every acknowledgement of "
                         "the job)\n")
        return INVALID_INPUT
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    if not args.target:
        done, count = change_store(store, "unack", lambda: store.unack(args.job))
        if not done:
            return FAILURE
        sys.stdout.write("removed %d acknowledgement(s) of %s\n" % (count, args.job))
        return SUCCESS
    item, code = _named(store, args)
    if item is None:
        return code
    done, count = change_store(store, "unack", lambda: store.unack(item.job, [args.target]))
    if not done:
        return FAILURE
    if not count:
        sys.stderr.write("streamwright state unack: %s %s is not acknowledged\n" % (item.what, args.target))
        return FAILURE
    sys.stdout.write("%s %s: acknowledgement removed; the console lists it under Needs attention while it needs a "
                     "person\n" % (item.what, args.target))
    return SUCCESS


def cmd_acks(args) -> int:
    """acks: the acknowledgements (of one job), newest first."""
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    acks = read_store(store, lambda: store.list_acks(args.job))
    if acks is None:
        return FAILURE
    if args.json:
        sys.stdout.writelines(json.dumps(ack, default=str, sort_keys=True) + "\n" for ack in acks)
        return SUCCESS
    if not acks:
        sys.stdout.write("no acknowledgement%s in %s\n" % (" of %s" % args.job if args.job else "", store.target))
        return SUCCESS
    write_table([title for title, _ in _COLUMNS],
                [[first_line(ack[key]) if key == "note" else str(ack[key] or "-") for _, key in _COLUMNS]
                 for ack in acks])
    return SUCCESS
