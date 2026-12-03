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
The batch loop and its delivery guarantees, shared by every job engine. No engine import: the engine's work is behind
`Executor.execute`.

One batch:
  1. poll messages (if the job consumes a broker) and pin them with the batch time in the manifest   received
  2. execute: build the steps, save the manifest (pinned values) before the first write, then write each output
     that has no receipt; every write is fenced by the lease and recorded with its receipt              processing
  3. all outputs written: the status and the outbox events are stored in ONE transaction               committed
  4. the messages are acknowledged (only now: the outbox is durable)                                   acked
  5. the outbox is relayed (at least once, stable dedupe keys); outputs over apply results written     completed

A batch's manifest `carry` section is copied into the next batch (an executor keeps bookmarks there).
Everything a run sees is its job's and scope's (runtime.state.scope): batches, job keys, carried values, sequences and
the outbox. The lease holds the scope's token (or runtime.state.lease's), the lock tokens and the tokens pinned by the
scope's unfinished batches; the run holds its leases for all its passes (streamwright.core.jobs.run_leases); a
batch's manifest pins its inputs, and resuming it rebuilds the work from them (`prepare`).
A crash anywhere is repaired by the next start: unfinished batches resume from their manifest (outputs with a
receipt are not rerun; a committed batch is never re-executed), then the outbox is relayed, then new work starts. A
failed batch is dealt with by the scope's next run, before new work, as runtime.state.failed_job_policy says: abandon
(the default) gives it up; retry resumes it from the status it failed from while it has been started fewer than
max_job_attempts times; block (and retry after the last attempt) stops the job until `streamwright state retry` or
`abandon`. A relay failure is reported on its own and never marks a batch failed, except rows an apply output rejected
under on_row_error: fail, above its error_threshold or by an error rule's then: fail (their batch fails); retrying that
batch sends again only its failed rows of such outputs, the ignored ones excepted, and the rows not sent (never an
applied row; in-flight rows keep their recovery rules). An output over apply results that fails fails its batch, whose
retry sends nothing again. The run's heartbeat renews its leases while it runs; a worker that lost one stops at its
next fenced write (StaleLeaseError).
"""

import datetime
import json
import logging
import time
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from streamwright.core.jobs import outbox, payload
from streamwright.core.jobs.batch_work import (
    batch_work,
    broker_watermarks,
    delivered_results,
    new_manifest,
    note_resumed,
)
from streamwright.core.jobs.locking import FailedJobPolicy, JobKeys, check_key, scope_token
from streamwright.core.jobs.run_leases import RunLeases
from streamwright.core.jobs.run_names import batch_id, log_event, owner_id
from streamwright.core.jobs.state import JobKeyTakenError, LeaseHeldError, StaleLeaseError
from streamwright.core.jobs.types import BUSY_EXIT, ERROR_TEXT_LIMIT, Broker, Message
from streamwright.core.runtime.logs import log_context
from streamwright.core.runtime.logs.context import current_context

__all__ = [
    "DEFAULT_MAX_MESSAGES",
    "ERROR_TEXT_LIMIT",
    "MODES",
    "BrokerCall",
    "RelayError",
    "Runner",
    "RunnerError",
    "batch_id",
    "log_event",
    "owner_id",
]

LOG = logging.getLogger("streamwright.jobs.runner")
MODES = ("once", "drain", "available_now", "follow")
DEFAULT_MAX_MESSAGES = 500


class RunnerError(Exception):
    """The job stopped: a batch failed, or a failed batch waits for retry or abandon."""


class RelayError(RunnerError):
    """Relaying the outbox failed (or an apply output stopped); the batches stay acked, the next run relays them."""


@dataclass(frozen=True)
class BrokerCall:
    """A broker with the arguments of the step (consume) or output (publish) that uses it."""
    broker: Broker
    arguments: Mapping[str, Any]


def _canonical(value):
    return json.dumps(value, sort_keys=True, default=str)


def _now_iso():
    return datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class Runner:
    _PIN_ATTEMPTS = 3

    def __init__(self, job_name, state, executor=None, consumer=None, publishers=None, *, redact=None,
                 lease_seconds=300, heartbeat_seconds=None, engine_metadata=None, owner=None, log=None,
                 clock=_now_iso, sleep=time.sleep, scope="", lock=None, prepare=None, failed_jobs=None,
                 applier=None, input_payload=None, after_relay=None, run_id=None, timezone="UTC", leases=None,
                 job_keys=None):
        """
        consumer:   BrokerCall of the job's consume step, or None
        publishers: {output name: BrokerCall} for the outputs that publish events
        applier:    the Applier of the outputs that apply operations (streamwright.core.jobs.apply), or None
        input_payload: the run's input payload (streamwright.core.jobs.payload): pinned in its new batch
        redact:     callable applied to every error text that is logged or stored
        scope:      runtime.state.scope ("" for none)
        lock:       a LockPlan (tokens, item tokens, policy, timeout; inputs(lease) -> a new batch's pinned inputs)
        prepare:    inputs -> the Executor for a batch with those pinned inputs (else `executor` runs every batch)
        failed_jobs: a FailedJobPolicy (default: abandon)
        after_relay: built -> None, called after each relay (also one that failed): `built` is the batch this run
                    executed last (its steps are still built), or None
        run_id:     the run's id, pinned in its new batches ({run_id} in file names); default: its request id
        timezone:   runtime.timezone, pinned in its new batches: the dates of read paths and file names
        leases:     the RunLeases of the run (its fan-out passes share them); default: its own, as `owner` with a
                    heartbeat every `heartbeat_seconds` (a third of `lease_seconds`), closed when run() ends
        job_keys:   JobKeys (runtime.state job_key_unique, keep_job_keys); default: unique per scope, kept
        """
        self.job_name, self.state, self.executor, self.scope = job_name, state, executor, scope or ""
        self.consumer, self.publishers, self.applier = consumer, dict(publishers or {}), applier
        self.input_payload, self.redact = input_payload, redact or (lambda text: text)
        self.lease_seconds = int(lease_seconds)
        self.engine_metadata, self.log = dict(engine_metadata or {}), log or log_event
        self.leases, self._own_leases = leases or RunLeases(owner, every=heartbeat_seconds or max(
            1, self.lease_seconds // 3), log=self.log, redact=self.redact), leases is None
        self.owner = self.leases.owner
        self.clock, self.sleep, self.lock, self.prepare = clock, sleep, lock, prepare
        self.failed_jobs, self.job_keys = failed_jobs or FailedJobPolicy(), job_keys or JobKeys()
        self.lease, self.inputs = None, None    # its lease; the pinned inputs of this run's new batches
        self._executors = {}
        self.processed = []                  # batch ids this run processed (new and resumed)
        self.skipped = False                 # the lock policy pruned all this run's work
        self.error = None                    # the (redacted) reason the run stopped
        self.lease_held = False              # it stopped because another run holds the job's lease (retry later)
        self.after_relay, self.run_id, self.timezone = after_relay, run_id, timezone or "UTC"
        self.built = None                    # the batch this run executed last
        self.own = []                        # with run_id: the batches it processed that a run of that id made

    # --- public ---------------------------------------------------------------------------------------------

    def acquire(self):
        """
        Takes the lease: the scope's token, the lock's tokens and the tokens the scope's unfinished batches pinned
        (needed), and the lock's item tokens (prunable). Raises LeaseHeldError (policy fail, or wait timed out).
        """
        lock = self.lock
        policy, timeout = (lock.policy, lock.timeout) if lock else ("fail", 0.0)
        for _ in range(self._PIN_ATTEMPTS):
            pinned = self._pinned_tokens()
            needed = tuple(dict.fromkeys((*(lock.tokens if lock else (scope_token(self.scope),)), *pinned)))
            self.lease = self.leases.take(self.state, self.job_name, needed, lock.item_tokens if lock else (),
                                          seconds=self.lease_seconds, policy=policy, timeout=timeout, scope=self.scope)
            if not self.lease.epoch or self._pinned_tokens() <= set(self.lease.tokens):
                return self.lease
            self._release()                 # an unfinished batch appeared while we waited: take its tokens too
        raise LeaseHeldError("job %s: the tokens of its unfinished batches keep changing" % self.job_name)

    def _pinned_tokens(self):
        pinned = set()
        for batch in self.state.list_incomplete_batches(self.job_name, self.scope):
            pinned.update(((batch.get("tokens") or {}).get("accepted")) or ())
        return pinned

    def run(self, mode="once", interval=10, max_messages=DEFAULT_MAX_MESSAGES, job_key=None, max_wait=30):
        """
        mode: once | drain | available_now | follow (all but once need a consumer: without one every batch is new
        work). max_messages 0 = recover and relay only. Returns an exit code (BUSY_EXIT: another run holds the lease).
        """
        self._check_run(mode, max_messages, job_key)
        try:
            if self.lease is None:
                self.acquire()
        except LeaseHeldError as exc:
            self.lease_held = True
            self._release(done=True)
            return self._stop("lease_held", exc, BUSY_EXIT)
        except BaseException:                           # its store failed, say: nothing is left held
            self._release(done=True)
            raise
        if not self.lease.epoch:
            self._release(done=True)
            return self._skip()
        try:
            if self.lease.pruned_tokens:
                self.log("lock_pruned", accepted=[t for t in self.lease.tokens if t],
                         pruned=list(self.lease.pruned_tokens))
            self.inputs = self.lock.inputs(self.lease) if self.lock else None
            self._recover()
            self._relay()
            if max_messages == 0:
                return 0
            if self.lock and self.inputs is None:
                return self._skip()
            watermarks = broker_watermarks(self.consumer, self.log) if mode == "available_now" else None
            while True:
                self.leases.check(self.lease)
                processed = self._next_batch(max_messages, job_key, max_wait, watermarks)
                if mode == "once" or (mode in ("drain", "available_now") and not processed):
                    return 0
                if not processed:
                    self.sleep(interval)
        except StaleLeaseError as exc:
            return self._stop("lease_lost", exc)
        except RunnerError as exc:
            return self._stop("stopped", exc)
        except KeyboardInterrupt:
            self.log("interrupted")
            return 130
        finally:
            self._release(done=True)

    def _check_run(self, mode, max_messages, job_key):
        if mode not in MODES:
            raise ValueError("unknown run mode %r (%s)" % (mode, ", ".join(MODES)))
        if mode != "once" and self.consumer is None and max_messages:
            raise ValueError("run mode %s needs a broker consumer" % mode)
        if job_key is not None:
            check_key("the job key", job_key)

    def _skip(self):
        """Records a run the lock policy pruned entirely (status skipped) and returns 0."""
        self.skipped = True
        accepted = [t for t in self.lease.tokens if t] if self.lease.epoch else []
        skipped = list(self.lease.pruned_tokens)
        name = "%s-skipped-%s" % (batch_id(self.job_name, self.scope, 0)[:-9], uuid.uuid4().hex[:12])
        self.state.record_skipped(self.job_name, name, {"batch_ts": self.clock()}, scope=self.scope,
                                  tokens={"accepted": accepted, "skipped": skipped})
        self.log("skipped", job_id=name, pruned=skipped)
        return 0

    def _stop(self, event, exc, code=1):
        self.error = self.redact(str(exc))
        self.log(event, error=self.error)
        return code

    def _release(self, done=False):
        """Hands the lease back (again: nothing; a failed release is logged); `done`: the run's own leases close."""
        if self.lease is not None:
            self.leases.release(self.lease)
        if done and self._own_leases:
            self.leases.close()

    # --- recovery -------------------------------------------------------------------------------------------

    def _recover(self):
        for batch in self.state.list_incomplete_batches(self.job_name, self.scope):
            status = self._failed(batch) if batch["status"] == "failed" else batch["status"]
            if status is None:
                continue                                # abandoned
            if batch["status"] != "failed":
                self.log("resume", job_id=batch["batch_id"], status=status)
            note_resumed(self.state, self.lease, batch)
            self._process(batch["batch_id"], batch["batch_sequence"], batch["manifest"], status)

    def _failed(self, batch):
        """
        A failed batch under the failed-job policy: abandoned (None), moved back to work (its status), or RunnerError.
        A retry puts the batch's failed rows of the apply outputs whose rejected rows fail a batch (on_row_error: fail,
        or continue with a error_threshold) back to pending (the relay resends).
        """
        name, error, policy = batch["batch_id"], batch.get("error") or "no detail", self.failed_jobs
        if policy.policy == "abandon":
            self.state.record_batch(self.lease, name, "abandoned", batch["manifest"], error=batch.get("error"))
            key = batch["job_key"] and {"job_key": "%s (%s)" % (batch["job_key"], "a later run with it does nothing"
                                        if self.state.find_batch_by_job_key(self.job_name, batch["job_key"],
                                                                            self.job_keys.key_scope(batch["scope"]))
                                        else "released: nothing was sent, a later run with it runs again")}
            self.log("abandoned", job_id=name, reason="failed job policy abandon", **(key or {}), error=error)
            return None
        reason = policy.refusal(batch)
        if reason:
            raise RunnerError("batch %s failed earlier and is not retried (%s): `streamwright state retry|abandon "
                              "--url URL %s` retries or abandons it; its error: %s" % (name, reason, name, error))
        resend = [] if batch["manifest"].get("delivered") else [
            output for output, call in (self.applier.calls if self.applier else {}).items() if call.fails_on_rejects]
        status = self.state.retry_batch(self.lease, name, resend=resend)
        attempt = "%d of %d" % (int(batch.get("attempts") or 1) + 1, policy.max_attempts)
        self.log("retry", job_id=name, attempt=attempt, resumes_from=status, error=error)
        return status

    def _executor_for(self, manifest):
        """The executor of a batch: built from its pinned inputs (else this run's) when the engine prepares them."""
        if self.prepare is None:
            return self.executor
        inputs = manifest.get("inputs") or self.inputs
        key = _canonical(inputs)
        if key not in self._executors:
            self._executors[key] = self.prepare(inputs)
        return self._executors[key]

    # --- one new batch --------------------------------------------------------------------------------------

    def _next_batch(self, max_messages, job_key, max_wait, watermarks):
        messages = []
        if self.consumer is not None:
            broker, arguments = self.consumer.broker, self.consumer.arguments
            messages = broker.poll(arguments, int(broker.poll_limit(arguments, max_messages)),
                                   broker.poll_wait_seconds(arguments, max_wait), watermarks=watermarks)
            if not messages:
                return False
            job_key = None
        key_scope = self.job_keys.key_scope(self.scope)
        if job_key is not None and self.state.find_batch_by_job_key(self.job_name, job_key, key_scope):
            self.log("skip", job_key=job_key, reason="a batch with this job key already ran")
            return False
        sequence = self.state.next_batch_sequence(self.lease, self.scope)
        name = batch_id(self.job_name, self.scope, sequence)
        request = current_context().get("request_id")       # the run (or serve request) that made the batch
        manifest = new_manifest(self, messages, request, keyed=job_key is not None)
        fixed = [t for t in (self.lock.tokens if self.lock else ()) if t]
        tokens = {"accepted": fixed + list((self.inputs or {}).get("tokens") or ()),
                  "skipped": list(self.lease.pruned_tokens)}
        metadata = dict(self.engine_metadata, **({"request_id": request} if request else {}))
        try:
            self.state.record_batch(self.lease, name, "received", manifest, batch_sequence=sequence, scope=self.scope,
                                    job_key=job_key, key_scope=key_scope, tokens=tokens,
                                    engine_metadata=metadata or None)
        except JobKeyTakenError as exc:                     # another run claimed the key meanwhile
            self.log("skip", job_key=job_key, reason=str(exc))
            return False
        self._process(name, sequence, manifest, "received")
        return True

    def _process(self, batch_id, sequence, manifest, status):
        with log_context(job_id=batch_id, scope=self.scope):
            self.processed.append(batch_id)
            if self.run_id and manifest.get("run_id") == self.run_id:
                self.own.append(batch_id)
            try:
                if status in ("received", "processing"):
                    self._execute(batch_id, sequence, manifest, status)
                    self.built = batch_id
                    status = "committed"
                if status == "committed":
                    messages = [Message(**m) for m in manifest.get("messages") or ()]
                    if messages:
                        self.consumer.broker.ack(messages, self.consumer.arguments)
                    self.state.record_batch(self.lease, batch_id, "acked", manifest)
            except (StaleLeaseError, KeyboardInterrupt):
                raise
            except Exception as exc:
                raise self._batch_failed(batch_id, manifest, exc) from None
            self._relay()
            self._after_delivery(batch_id, sequence, manifest)
            self.state.record_batch(self.lease, batch_id, "completed", payload.settle(manifest))
            self.log("completed", job_id=batch_id)

    def _batch_failed(self, batch_id, manifest, exc):
        """Records the batch failed (the redacted error); the RunnerError to raise."""
        text = self.redact("%s: %s" % (type(exc).__name__, exc))[:ERROR_TEXT_LIMIT]
        self.log("batch_failed", job_id=batch_id, error=text)
        self.state.record_batch(self.lease, batch_id, "failed", manifest, error=text)
        return RunnerError("batch %s failed: %s" % (batch_id, text))

    def _after_delivery(self, batch_id, sequence, manifest):
        """The outputs over the batch's apply results (the executor's `delivered_outputs`), once its rows were sent;
        a failure fails the batch, `delivered`: a retry sends none of its rows again."""
        executor = self._executor_for(manifest)
        if not getattr(executor, "delivered_outputs", ()):
            return
        try:
            results = delivered_results(self.state, self.job_name, batch_id, self.applier.calls if self.applier else ())
            with batch_work(self, batch_id, sequence, manifest) as (context, done, hooks):
                executor.write_delivered(context, manifest, done, hooks, results)
        except (StaleLeaseError, KeyboardInterrupt):
            raise
        except Exception as exc:
            manifest["delivered"] = True
            raise self._batch_failed(batch_id, manifest, exc) from None

    def _execute(self, batch_id, sequence, manifest, status):
        if status == "received":
            self.state.record_batch(self.lease, batch_id, "processing", manifest)
        executor = self._executor_for(manifest)
        with batch_work(self, batch_id, sequence, manifest) as (context, done, hooks):
            result = executor.execute(context, manifest, done, hooks)
        outputs = {item.get("name"): item for item in (getattr(executor, "job", None) or {}).get("outputs") or ()}
        events = outbox.entries(result.events, self.publishers, self.applier, outputs)
        self.state.commit_batch(self.lease, batch_id, manifest, events, result.schema_signatures)
        if result.schema_reports:
            rejected = sum(1 for r in result.schema_reports if r.status == "rejected")
            self.log("batch_files", job_id=batch_id, read=len(result.schema_reports) - rejected, rejected=rejected,
                     drifted=sum(1 for r in result.schema_reports if r.status == "drift"))

    # --- outbox ---------------------------------------------------------------------------------------------

    def _relay(self):
        try:
            outbox.relay(self.state, self.lease, job_name=self.job_name, scope=self.scope, publishers=self.publishers,
                         applier=self.applier, log=self.log)
        except outbox.OutboxError as exc:
            raise RelayError(self.redact(str(exc))) from None
        finally:
            if self.after_relay is not None:
                self.after_relay(self.built)
