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

"""An executor's fenced work on a batch (the batch runner's), and the results its apply outputs have."""

import contextlib
import json

from streamwright.core.jobs import payload
from streamwright.core.jobs.state.keys import KEEP_JOB_KEYS
from streamwright.core.jobs.types import BatchContext, ExecutionHooks
from streamwright.core.runtime.logs.context import current_context

__all__ = ["batch_work", "broker_watermarks", "delivered_results", "new_manifest", "note_resumed"]


def new_manifest(runner, messages, request, *, keyed):
    """
    The manifest of the runner's next batch: its time, what the scope's last completed batch carries (e.g. source
    bookmarks), its messages, run id (`request`: the run's request id), pinned inputs and payload; `keyed` (it has a
    job key): how long the key is kept once done (runtime.state.keep_job_keys).
    """
    last = runner.state.find_latest_completed_batch(runner.job_name, runner.scope)
    manifest = {"batch_ts": runner.clock(), "pinned": {}, "carry": dict(last["manifest"].get("carry") or {})
                if last else {}, "messages": [m.to_dict() for m in messages], "timezone": runner.timezone}
    if runner.run_id or request:
        manifest["run_id"] = runner.run_id or request
    if runner.inputs is not None:
        manifest["inputs"] = json.loads(json.dumps(runner.inputs, sort_keys=True, default=str))
    if runner.input_payload is not None:
        payload.pin(manifest, runner.input_payload)
    if keyed and runner.job_keys.keep is not None:
        manifest[KEEP_JOB_KEYS] = runner.job_keys.keep
    return manifest


@contextlib.contextmanager
def batch_work(runner, batch_id, sequence, manifest):
    """
    (context, done, hooks) of an executor's work on a batch: its BatchContext, its receipts, and hooks whose writes
    are fenced by the runner's lease (the run's heartbeat renews it; fenced once more at the end).
    """
    context = BatchContext(batch_id, sequence, manifest["batch_ts"], runner.job_name, runner.lease.epoch,
                           runner.state.store_identity(), runner.engine_metadata, runner.scope,
                           manifest.get("run_id") or "", manifest.get("timezone") or "UTC")
    done = runner.state.get_receipts(runner.job_name, batch_id)
    state, lease = runner.state, runner.lease

    def fence():
        runner.leases.check(lease)               # the heartbeat found a row lost
        state.check_lease(lease)

    yield context, done, ExecutionHooks(
        fence=fence,
        save_manifest=lambda pinned: state.record_batch(lease, batch_id, "processing", pinned),
        record_receipt=lambda receipt, pinned: state.record_receipt(lease, batch_id, receipt, pinned))
    fence()


def broker_watermarks(consumer, log):
    """Where the consumer's broker ends now (available_now runs to it), logged; None when it cannot say."""
    if consumer is None or not consumer.broker.supports_watermarks:
        return None
    found = consumer.broker.watermarks(consumer.arguments)
    log("watermarks", watermarks=str(found))
    return found


def delivered_results(state, job_name, batch_id, outputs):
    """
    {apply output: [(payload, (sequence, status, result, error code, error message))]}: every row the batch has of
    `outputs` and how it fared, whichever run sent it.
    """
    found = {name: [] for name in outputs}
    for row in state.list_events(job_name, batch_id, payloads=True):
        if row["output_name"] in found:
            found[row["output_name"]].append((row["payload"], (
                row["event_sequence"], row["status"], row["result"], row["error_code"], row["error_message"])))
    return found


def note_resumed(state, lease, batch):
    """A batch an earlier run made, resumed or retried by this one: noted (`resumed_by`), so its run page finds it."""
    request = current_context().get("request_id")
    if request and request != (batch.get("engine_metadata") or {}).get("request_id"):
        state.mark_batch_resumed(lease, batch["batch_id"], request)
