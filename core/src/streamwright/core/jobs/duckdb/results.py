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

"""The result of a DuckDBJob run, and of a runtime.fan_out run (one entry per item in `passes`)."""

from dataclasses import dataclass, field

from streamwright.core.jobs.duckdb.writers.response import merge_responses, redact_response
from streamwright.core.jobs.lookups.passes import failed_items, item_entry, passes_exit, walk_passes
from streamwright.core.jobs.lookups.resolver import fan_out_summary
from streamwright.core.jobs.types import BUSY_EXIT, written_files

__all__ = ["RunResult", "apply_counts", "combine_passes", "describe_output", "output_counts", "pass_result"]


@dataclass
class RunResult:
    exit_code: int
    job_name: str
    plan: str
    batches: list[str] = field(default_factory=list)
    outputs: dict[str, int | None] = field(default_factory=dict)      # output -> rows, from the receipts
    skipped: set[str] = field(default_factory=set)                    # outputs already committed in an earlier attempt
    error: str | None = None
    # output -> where it wrote: its files (a file_name template's, split_by's), else its destination
    locations: dict[str, list[str]] = field(default_factory=dict)
    lock_skipped: bool = False                                        # the lock policy pruned all the run's work
    lease_held: bool = False                                          # stopped: another run holds the job's lease
    passes: list[dict] = field(default_factory=list)                  # runtime.fan_out: an entry per item (a tree)
    fan_out: dict | None = None                                       # runtime.fan_out's over and as (nested)
    rejected: dict[str, int] = field(default_factory=dict)            # apply output -> rows the vendor rejected
    # the apply outputs: their `outputs` count is the rows applied (not written), `rejected` the rows refused
    apply_outputs: set[str] = field(default_factory=set)
    # response output -> {rows, total, complete, truncated[, reason]}: the rows returned to the caller (redacted)
    responses: dict[str, dict] = field(default_factory=dict)


def output_counts(name, rows, rejected, apply_outputs):
    """
    What an output did, for a summary: a table or file output's {rows} written; an apply output's {rows, applied,
    rejected} (rows: applied, kept for the readers that know only `rows`).
    """
    if name in apply_outputs:
        return {"rows": rows, "applied": rows, "rejected": rejected.get(name, 0)}
    return {"rows": rows, **({"rejected": rejected[name]} if rejected.get(name) else {})}


def describe_output(name, rows, rejected, apply_outputs):
    """An output's part of a run's recap line: `orders 120 rows`, `upload 2 applied, 2 rejected`."""
    if name in apply_outputs:
        return "%s %s applied%s" % (name, "?" if rows is None else rows,
                                    ", %d rejected" % rejected[name] if rejected.get(name) else "")
    return "%s %s rows" % (name, "?" if rows is None else rows)


def apply_counts(counts):
    """An applier's counts as (rows applied per apply output, rows rejected per apply output that had any)."""
    return ({name: count["applied"] for name, count in counts.items()},
            {name: count["failed"] for name, count in counts.items() if count["failed"]})


def combine_passes(job_name, outcomes, levels, redact, *, busy_stops=True):
    """
    One RunResult for the passes of runtime.fan_out's `levels` (outermost first): every batch, the outputs' rows
    summed, the responses' rows one pass after another, and a `passes` entry per item of the outermost level (an outer
    level's entry holds its items' in its own `passes`). Items another run held (busy) make the run busy (BUSY_EXIT)
    unless none failed and `busy_stops` is False (lock policy prune: they were skipped).
    """
    total = RunResult(0, job_name, "", fan_out=fan_out_summary(levels))
    total.passes = [_entry(outcome, total, levels[1:], redact) for outcome in outcomes]
    total.exit_code = passes_exit(outcomes, busy_stops=busy_stops)
    if total.exit_code == 1:
        failed = [entry["item"] for entry in total.passes if entry["status"] in ("failed", "not_run")]
        total.error = failed_items(failed, total.passes, levels[0]["as"])
    elif total.exit_code == BUSY_EXIT:
        busy = [entry["item"] for entry in total.passes if entry["status"] == "busy"]
        total.error = "%d of %d %s(s) busy, another run holds their lease: %s" % (
            len(busy), len(total.passes), levels[0]["as"], ", ".join(busy))
    leaves = [entry for _, entry in walk_passes(total.fan_out, total.passes) if "passes" not in entry]
    total.lock_skipped = bool(leaves) and all(entry["status"] == "skipped" for entry in leaves)
    total.lease_held = total.exit_code == BUSY_EXIT
    return total


def _entry(outcome, total, inner, redact):
    """A `passes` entry (and its items', for an outer item), its pass's result added to `total`."""
    if outcome.passes is not None:
        return item_entry(outcome, [_entry(found, total, inner[1:], redact) for found in outcome.passes],
                          inner[0]["as"], redact)
    result = outcome.result
    entry = {"item": outcome.label, "status": outcome.status}
    if result is not None:
        total.plan = total.plan or result.plan
        total.batches.extend(result.batches)
        total.skipped.update(result.skipped)
        total.apply_outputs.update(result.apply_outputs)
        merge_responses(total.responses, result.responses)
        for name, rows in result.rejected.items():
            total.rejected[name] = total.rejected.get(name, 0) + rows
        for name, rows in result.outputs.items():
            total.outputs[name] = None if rows is None or total.outputs.get(name, 0) is None else \
                total.outputs.get(name, 0) + rows
            total.locations.setdefault(name, []).extend(result.locations.get(name, ()))
        entry.update(status="skipped" if result.lock_skipped and not result.exit_code else outcome.status,
                     job_ids=list(result.batches), outputs=dict(result.outputs),
                     **({"rejected": dict(result.rejected)} if result.rejected else {}))
    error = redact("%s: %s" % (type(outcome.error).__name__, outcome.error)) if outcome.error is not None \
        else result.error if result is not None and result.exit_code else None
    if error:
        entry["error"] = error
    return entry


def pass_result(code, name, plan, runner, store, *, applier, adapters, delivered, redact, own=None):
    """
    The RunResult of a run: each output's rows (an apply output's: the rows applied), its files, and the rows of its
    response outputs (redacted). `own` (a run with a run id: streamwright serve): the files and responses of only these
    batches - a resumed batch another request made is finished, but never shown to this run's caller.
    """
    outputs, rejected = apply_counts(applier.counts)
    responses = {output: redact_response(entry, redact) for adapter in adapters.values()
                 for output, entry in adapter.returned(own).items()}
    answering = {output for adapter in adapters.values() for output in adapter.returned()}
    outputs.update((output, responses[output]["total"]) for output in delivered.outputs if output in responses)
    locations = {}
    skipped = set()
    for batch_id in runner.processed:            # (drain, follow: many batches; their rows add up)
        for output, receipt in store.get_receipts(name, batch_id).items():
            rows = receipt.get("rows")
            outputs[output] = None if rows is None or outputs.get(output, 0) is None else outputs.get(output, 0) + rows
            if output not in answering and (own is None or batch_id in own):
                locations.setdefault(output, []).extend(written_files(receipt) or [receipt.get("destination")])
            if receipt.get("already_committed"):
                skipped.add(output)
    return RunResult(code, name, plan.describe(), list(runner.processed), outputs, skipped, runner.error, locations,
                     runner.skipped, lease_held=runner.lease_held, rejected=rejected,
                     apply_outputs=set(applier.calls), responses=responses)
