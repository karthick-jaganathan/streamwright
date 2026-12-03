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
Response outputs that read an apply output's results: they run once the batch's rows were delivered, in the run's
session, where the steps and `input` of the batch the run built are still there.

An apply output's results are a table named after it: the rows the output sent (its columns) and `outcome`
(status, error_code, error_message, result JSON, row), as an apply output's `log:` sees them; a batch that sent no
row of the output has an empty one. So a response can join what was sent and how it fared with the rows the job
decided not to send:

    SELECT i.name, coalesce(c.outcome.status, 'not_sent') AS status
    FROM input AS i LEFT JOIN create_campaigns AS c ON c."campaign.name" = i.name

A batch delivered in a run that did not build it (held rows resent, a crash between commit and delivery) has no
steps: a response that reads more than the results is then `complete: false, reason: steps-not-built`. An output that
writes the results (a table, a file) reads only them, from every row of the batch (`delivered_tables`). Its rows are
still returned, but `complete` is false, when the delivery was cut short (`delivery-incomplete`: the outcomes so far)
or the batch built rows of the output that were not delivered (`not-delivered`). A response that cannot run is
incomplete (`reason: failed`) and logged; the rows were sent regardless.
"""

import contextlib
import logging
import tempfile

import duckdb

from streamwright.core.jobs.apply.log import empty_results, pinned_results, results_table
from streamwright.core.jobs.duckdb.writers.response import DEFAULT_MAX_ROWS
from streamwright.core.jobs.plan import sql_table_reads
from streamwright.core.jobs.refs import RefError, neutral_sql, substitute
from streamwright.core.jobs.step_log import StepLogError
from streamwright.core.sql.quote import quote_ident

__all__ = ["DELIVERY_INCOMPLETE", "NOT_DELIVERED", "STEPS_NOT_BUILT", "DeliveredResponses", "delivered_tables",
           "reads_results"]

LOG = logging.getLogger("streamwright.duckdb")
STEPS_NOT_BUILT = "steps-not-built"
DELIVERY_INCOMPLETE = "delivery-incomplete"
NOT_DELIVERED = "not-delivered"
_TEMP = "CREATE OR REPLACE TEMP TABLE"


def reads_results(item, apply_outputs):
    """The apply outputs whose results a response output's `sql` reads (empty: it runs with the other outputs)."""
    if not isinstance(item.get("sql"), str):
        return frozenset()
    return frozenset(sql_table_reads(neutral_sql(item["sql"]))) & frozenset(name.lower() for name in apply_outputs)


@contextlib.contextmanager
def delivered_tables(con, results, columns):
    """
    The results of the apply outputs in `results` ({output: [(payload, outcome)]}: every row of the batch, whichever
    run sent it) as TEMP tables named after them while the block runs; an output without rows takes its `columns`
    pinned when the batch was built ({output: [(column, type)]}).
    """
    made = []
    try:
        with tempfile.TemporaryDirectory(prefix="sw-delivered-") as folder:
            for output, rows in sorted(results.items()):
                made.append(output)
                if rows:
                    results_table(con, output, rows, folder, create=_TEMP)
                else:
                    pinned_results(con, output, columns.get(output) or (), create=_TEMP)
        yield
    finally:
        for name in reversed(made):
            con.execute("DROP TABLE IF EXISTS %s" % quote_ident(name))


def _source(item, constants):
    """What an apply output sends: its sql (its batch constants rendered) or its step."""
    if not item.get("sql"):
        return quote_ident(item["step"])
    return "(%s)" % (substitute(item["sql"], {}, constants, 0) if "{{" in item["sql"] else item["sql"])


class DeliveredResponses:
    """The response outputs of a run that read apply results; `delivered` and `relayed` are the Applier's and Runner's
    hooks."""

    def __init__(self, session, job, adapters, apply_outputs, redact, *, state=None):
        """`state`: the job's state store, where each batch pinned its time (`{{ batch.ts }}`)."""
        self.session, self.adapters, self.redact, self.state = session, adapters, redact, state
        self.apply_outputs = {name.lower(): name for name in apply_outputs}
        self.job = job                                # the job of the batch built last (its pinned values)
        self.results = {}                             # batch -> {apply output: [(payload, outcome)]}
        self.cut_short = set()                        # (batch, apply output) whose delivery stopped part way
        self.responded = set()
        self.outputs = {item["name"]: reads_results(item, apply_outputs) for item in job.get("outputs") or ()
                        if self._returns(item) and reads_results(item, apply_outputs)}

    def _returns(self, item):
        connection = (self.job.get("connections") or {}).get(item.get("connection")) or {}
        adapter = self.adapters.get(connection.get("provider"))
        return adapter is not None and adapter.returns_rows

    def _adapter(self, item):
        return self.adapters[self.job["connections"][item["connection"]]["provider"]]

    def delivered(self, batch_id, output, outcomes, complete=True):
        """The Applier's on_results: keeps the outcomes of the apply outputs a response reads."""
        if any(output.lower() in reads for reads in self.outputs.values()):
            self.results.setdefault(batch_id, {}).setdefault(output.lower(), []).extend(outcomes)
            if not complete:
                self.cut_short.add((batch_id, output.lower()))

    def relayed(self, built):
        """The Runner's after_relay: the responses of the batch it built (once) and of other batches delivered."""
        batches = [batch for batch in self.results if batch != built]
        if built is not None and built not in self.responded:
            batches.append(built)
        for batch_id in batches:
            self._respond(batch_id, batch_id == built, self.results.pop(batch_id, {}))
            if batch_id == built:
                self.responded.add(built)

    def _constants(self, batch_id):
        """The batch's `{{ }}` constants, as its steps had them: its id and its pinned time."""
        batch = self.state.get_batch(self.job["name"], batch_id) if self.state is not None else None
        pinned = ((batch or {}).get("manifest") or {}).get("batch_ts")
        return {"batch.id": batch_id, **({"batch.ts": pinned} if pinned else {})}

    def _respond(self, batch_id, built, results):
        items = {item["name"]: item for item in self.job.get("outputs") or ()}
        steps = {item["name"].lower() for item in self.job.get("steps") or ()}
        for name, reads in sorted(self.outputs.items()):
            item, adapter = items[name], self._adapter(items[name])
            sent = {read for read, rows in results.items() if rows}
            if not built and (frozenset(sql_table_reads(neutral_sql(item["sql"]))) - reads or not reads <= sent):
                adapter.incomplete(name, STEPS_NOT_BUILT, batch_id)
                LOG.warning("output %s: batch %s was delivered by a run that did not build it: its response is "
                            "incomplete (%s)", name, batch_id, STEPS_NOT_BUILT)
                continue
            try:
                missing = self._run(item, adapter, reads, results, steps=steps, batch_id=batch_id)
                if any((batch_id, read) in self.cut_short for read in reads):
                    adapter.incomplete(name, DELIVERY_INCOMPLETE, batch_id)
                elif missing:
                    adapter.incomplete(name, NOT_DELIVERED, batch_id)
            except (duckdb.Error, StepLogError, OSError, RefError) as exc:
                adapter.incomplete(name, "failed", batch_id)
                LOG.warning("%s", self.redact("output %s: its response cannot run: %s" % (
                    name, str(exc).splitlines()[0])))

    def _run(self, item, adapter, reads, results, *, steps, batch_id):
        """Runs the response over the results; returns whether an apply output it reads built rows not delivered."""
        con, made, missing, constants = self.session.con, [], False, self._constants(batch_id)
        try:
            with tempfile.TemporaryDirectory(prefix="sw-response-") as folder:
                for read in sorted(reads):
                    output = self.apply_outputs[read]
                    if read in steps:
                        raise StepLogError("%s is both a step and an apply output" % output)
                    made.append(output)
                    if results.get(read):
                        results_table(con, output, results[read], folder, create=_TEMP)
                    else:
                        source = _source(next(o for o in self.job["outputs"] if o["name"] == output), constants)
                        missing = missing or (read not in results and con.execute(
                            "SELECT EXISTS (SELECT 1 FROM %s)" % (source,)).fetchone()[0])
                        empty_results(con, output, source, create=_TEMP)
            view = quote_ident("__response_%s" % item["name"])
            con.execute("CREATE OR REPLACE TEMP VIEW %s AS %s" % (view, substitute(item["sql"], {}, constants, 0)))
            made.append("__response_%s" % item["name"])
            adapter.respond(con, item["name"], view, item.get("max_rows") or DEFAULT_MAX_ROWS, batch_id)
            return missing
        finally:
            for name in reversed(made):
                kind = "VIEW" if name.startswith("__response_") else "TABLE"
                con.execute("DROP %s IF EXISTS %s" % (kind, quote_ident(name)))
