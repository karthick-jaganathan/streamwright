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
The passes of a runtime.fan_out run: the job once per item, `concurrency` at a time, in item order, and at most
`concurrency_per[column]` at once per value of an item's column (an item whose group is full is passed over until a
pass of that group ends). A level with a `fan_out` of its own runs, per item, the items of the level below (feeds per
account, each account `concurrency` feeds at a time): a pass is one item of the innermost level. With on_failure stop
no item of a level starts after one of it failed. An engine gives `run_one(label, config, secrets) -> (exit code,
result)`. An item another run holds (its lease, or its pass's) is busy: under lock policy fail or wait no item of its
level, nor of the levels above, starts after it; under prune the others run (lease_levels).
"""

import collections
import contextlib
import logging
import threading
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from typing import Any

from streamwright.core.jobs.lookups.providers import LookupExecNotAllowedError, LookupFailedError
from streamwright.core.jobs.lookups.resolver import describe_chain, item_context
from streamwright.core.jobs.types import BUSY_EXIT
from streamwright.core.runtime.logs import bind, fields, log_context

__all__ = ["ItemBusyError", "PassOutcome", "failed_items", "item_entry", "pass_batches", "pass_leaves", "passes_exit",
           "run_passes", "walk_passes"]

LOG = logging.getLogger("streamwright.lookups")


class ItemBusyError(Exception):
    """Another run holds the lease of an item (or of the run)."""


class _NoLeases:
    """The items' hook without a lease taken at a level (lease_levels.LeaseLevels is the other)."""
    policy = "fail"

    @staticmethod
    def hold(chain, outcomes):
        return contextlib.nullcontext()


@dataclass
class PassOutcome:
    label: str | None
    exit_code: int | None = None     # None: not run (on_failure stop)
    result: Any = None
    error: BaseException | None = None
    name: str | None = None          # its level's `as`
    passes: list | None = None       # an item of an outer level: the outcomes of its items (None: a pass)
    started: bool = False            # an item of an outer level: its items were listed
    busy: str | None = None          # another run held its lease: why

    @property
    def status(self):
        if self.busy is not None:
            return "busy"
        if self.passes is None:
            if self.exit_code is None and self.error is None:
                return "not_run"
            if self.error is None and self.exit_code == BUSY_EXIT:
                return "busy"
            return "ok" if self.error is None and not self.exit_code else "failed"
        if not self.started:
            return "not_run"
        statuses = {found.status for found in self.passes}
        if self.error is not None or "failed" in statuses:
            return "failed"
        return "busy" if "busy" in statuses else "failed" if "not_run" in statuses else "ok"


def pass_leaves(outcomes):
    """The passes of outcomes (an outer item's: its passes, depth first)."""
    for outcome in outcomes:
        if outcome.passes is None:
            yield outcome
        else:
            yield from pass_leaves(outcome.passes)


def pass_batches(outcomes):
    """The batches the passes of `outcomes` processed (results with `batches`)."""
    return [batch for found in pass_leaves(outcomes) for batch in getattr(found.result, "batches", None) or ()]


def passes_exit(outcomes, *, busy_stops=True):
    """
    A fan_out run's exit code: 1 when an item failed (or did not run after a failure), BUSY_EXIT when items were
    busy and that stops the run (`busy_stops`; lock policy prune skips them: 0), else 0.
    """
    def every(found):
        for outcome in found:
            yield outcome
            yield from every(outcome.passes or ())

    top = {outcome.status for outcome in outcomes}
    if any(outcome.status == "failed" for outcome in every(outcomes)) or ("not_run" in top and "busy" not in top):
        return 1
    return BUSY_EXIT if "busy" in top and busy_stops else 0


def walk_passes(fan_out, entries, path=()):
    """
    (path, entry) of every entry of a run's `passes`, an outer item after its items; `path`: ((as, item), ...) from
    the outermost level. `fan_out`: the run's summary of the levels ({over, as[, fan_out]}).
    """
    for entry in entries or ():
        found = (*path, (fan_out["as"], entry["item"]))
        if "passes" in entry:
            yield from walk_passes(fan_out.get("fan_out") or {}, entry["passes"], found)
        yield found, entry


def failed_items(failed, entries, name):
    """A level's failure: how many of its `entries` (named `name`) failed or did not run, and which."""
    return "%d of %d %s(s) failed or did not run: %s" % (len(failed), len(entries), name, ", ".join(failed))


def item_entry(outcome, entries, inner, redact):
    """
    The summary entry of an outer item: its status, its error (its own, or its items' failures) and its items'
    `entries`; `inner`: their level's `as`.
    """
    entry = {"item": outcome.label, "status": outcome.status, "passes": entries}
    failed = [found["item"] for found in entries if found["status"] in ("failed", "not_run")]
    if outcome.busy is not None:                 # its lease is another run's
        entry["error"] = redact(outcome.busy)
    elif outcome.error is not None:              # its items could not be listed
        entry["error"] = redact("%s: %s" % (type(outcome.error).__name__, outcome.error))
    elif failed:
        entry["error"] = failed_items(failed, entries, inner)
    elif outcome.started and all(found["status"] == "skipped" for found in entries):
        entry["status"] = "skipped"              # no item (on_empty: skip), or each one skipped
    return entry


def run_passes(lookups, run_one, *, concurrency=None, on_failure=None, serial=False, leases=None):
    """
    [PassOutcome] in item order (an outer level's items hold their own); KeyboardInterrupt stops the run (the passes
    running finish their batch). `concurrency` overrides the outermost level's, `on_failure` every level's; `serial`:
    one pass at a time; `leases`: the LeaseLevels holding each item's lease at its level.
    """
    if not lookups.levels:
        config, secrets = lookups.inputs()
        code, result = run_one(None, config, secrets)
        return [PassOutcome(None, code, result)]
    return _Levels(lookups, run_one, concurrency=concurrency, on_failure=on_failure, serial=serial,
                   leases=leases or _NoLeases()).run(())


class _Levels:
    """The run of every level's items: an outer item runs the level below's, a pass the job."""

    def __init__(self, lookups, run_one, *, concurrency, on_failure, serial, leases):
        self.lookups, self.run_one, self.on_failure, self.serial = lookups, run_one, on_failure, serial
        self.concurrency, self.leases = concurrency, leases
        self.busy = threading.Event()            # an item was busy (fail, wait): no level starts another

    def run(self, chain):
        """The outcomes of the items under `chain` (its outer items, outermost first); the items' lookup raises."""
        settings, depth = self.lookups.levels[len(chain)], len(chain)
        items = self.lookups.items(chain)
        if not items:
            LOG.warning("fan_out: %s gave no item%s: nothing to run", settings["over"], describe_chain(chain, " for "),
                        extra=fields(event="fan_out_empty"))
        inner = depth + 1 < len(self.lookups.levels)
        outcomes = [PassOutcome(label, name=settings["as"], passes=[] if inner else None) for label, _ in items]
        workers = 1 if self.serial else int((self.concurrency if depth == 0 else None) or settings["concurrency"])
        stop_on_failure = (self.on_failure or settings["on_failure"]) == "stop"
        caps = dict(settings.get("concurrency_per") or {})
        groups = _groups(items, caps)

        def one(index):
            label, item = items[index]
            path = (*chain, item)
            with log_context(job=self.lookups.job.get("name"), item=item_context(path)):
                LOG.info("%s %s: starting (%d of %d)", settings["as"], label, index + 1, len(items),
                         extra=fields(event="pass_start"))
                try:
                    with self.leases.hold(path, [outcomes[index]]):
                        self._item(path, outcomes[index])
                except ItemBusyError as exc:
                    outcomes[index].busy = str(exc)
                    LOG.warning("%s %s: busy, another run holds its lease (%s)", settings["as"], label, exc,
                                extra=fields(event="item_busy"))
                finally:
                    self.lookups.release(path)
            if outcomes[index].status == "busy" and self.leases.policy != "prune":
                self.busy.set()
            return outcomes[index]

        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="sw-pass") as pool:
            waiting, running, held, failed = list(range(len(items))), {}, collections.Counter(), False
            while waiting or running:
                if self.busy.is_set():              # no new item anywhere after a busy one: busy too
                    for index in waiting:
                        outcomes[index].busy = "not started: the run is busy (another run holds a lease it needs)"
                    waiting = []
                if failed and stop_on_failure:
                    waiting = []                    # no new item after a failure
                for index in list(waiting):         # in item order; one whose group is full is passed over
                    if len(running) >= workers:
                        break
                    if all(held[group] < caps[group[0]] for group in groups[index]):
                        waiting.remove(index)
                        held.update(groups[index])
                        running[pool.submit(bind(one), index)] = index
                if not running:
                    break
                done, _ = wait(running, return_when=FIRST_COMPLETED)
                for future in done:
                    index = running.pop(future)
                    held.subtract(groups[index])
                    failed = failed or future.result().status == "failed"
        return outcomes

    def _item(self, path, outcome):
        try:
            if outcome.passes is None:
                config, secrets = self.lookups.inputs(path)
                outcome.exit_code, outcome.result = self.run_one(path[-1].label, config, secrets)
            else:
                outcome.started = True
                outcome.passes = self.run(path)
        except LookupExecNotAllowedError:
            raise                                   # a usage error: no pass may run
        except Exception as exc:
            outcome.error = exc


def _groups(items, caps):
    """
    Per item, the (column, value) groups concurrency_per counts it in. A NULL value is not limited by its column
    (logged); a column no item has is an error (a misspelled cap would limit nothing).
    """
    if not caps:
        return [() for _ in items]
    rows = [item.value if isinstance(item.value, dict) else {} for _, item in items]
    for column in caps:
        if rows and not any(column in row for row in rows):
            raise LookupFailedError("fan_out.concurrency_per: no item has a column %r (columns: %s)" % (
                column, ", ".join(sorted(rows[0])) or "none"))
        unset = sum(1 for row in rows if row.get(column) is None)
        if unset:
            LOG.info("fan_out.concurrency_per: %d item(s) have no %s: not limited by it", unset, column,
                     extra=fields(event="fan_out_uncapped"))
    return [tuple((column, str(row[column])) for column in caps if row.get(column) is not None) for row in rows]
