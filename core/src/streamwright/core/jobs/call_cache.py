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
A call step's `cache`: the records its call fetched (before the step's `sql`), kept and replayed, so the identical
call of a run's passes, batches and threads - with `scope: store`, of later runs and other hosts too - reaches the API
once.

    cache: {scope: session | store, ttl: 6h, stale: 30m, key: "{{ config.manager_id }}"}

session (default): this run of the job, in its temporary folder (call_caches()); one thread fetches while the others
wait. store: the job's state store (sw_cache and its parts): a run claims a missing or expired answer
(its epoch fences it), stores the call's records in compressed parts as they arrive, then switches to them; another
run waits, or replays the expired answer within `stale`, as it does when a refresh fails before its first record.

The key is a hash of the job, the step, a fingerprint of the connection (its rendered settings and credentials:
only calls that sign in the same way share), `key` or else the call (service, method, arguments, or the request), and
the call's partition values. Answers are kept in parts of at most 5,000 records or 4 MB of JSON lines, zlib-compressed.
"""

import contextlib
import contextvars
import hashlib
import json
import os
import shutil
import tempfile
import threading
import time
import uuid
import zlib
from dataclasses import dataclass, field

from streamwright.core.config.inputs import InputError, parse_duration
from streamwright.core.jobs.cache_log import CacheLog, age_since
from streamwright.core.jobs.calls import batch_time
from streamwright.core.jobs.fields import Field
from streamwright.core.runtime import components
from streamwright.core.runtime.contract_terms import OperationKind
from streamwright.core.runtime.templates import render

__all__ = ["CACHE_FIELD", "CacheError", "cache_key", "cache_problems", "cached_records", "call_caches"]

PART_RECORDS, PART_BYTES = 5000, 4 * 1024 * 1024
CLAIM_SECONDS = 300                     # a refresh's claim, renewed with each part it stores
_WAIT_NOTE_SECONDS = 60                 # how often a run waiting for another's refresh says so
_WRITE_METHODS = frozenset(("PUT", "PATCH", "DELETE"))
_CALL_KEYS = ("service", "method", "arguments", "request", "paginator")
_SESSION = contextvars.ContextVar("streamwright_call_caches", default=None)

CACHE_FIELD = Field("object", fields={
    "scope": Field("string", enum=("session", "store"), default="session",
                   description="session: this run of the job (its passes, batches, threads); store: the job's state "
                               "store, for its later runs and other hosts too (`streamwright state migrate`)"),
    "ttl": Field(("string", "number"), description="how long an answer is fresh (30m, 6h; seconds): required with "
                                                   "store; with session, the run's whole length by default"),
    "stale": Field(("string", "number"), description="store: how long past its ttl an answer may stand in while "
                                                     "another run refreshes it, or when a refresh fails at once"),
    "key": Field("string", description="what makes two calls the same (default: the call itself), e.g. "
                                       "{{ config.manager_id }}; the job, step, connection and partition are always "
                                       "part of it"),
}, description="call steps: keep the records the call fetched (before `sql`) and replay them for the same call")


class CacheError(RuntimeError):
    """A cached answer cannot be had (another run's refresh never ends, or the answer was replaced while read)."""


def _seconds(value):
    return float(value) if isinstance(value, (int, float)) else parse_duration(str(value)).total_seconds()


def cache_problems(step, connection):
    """A call step's `cache:` problems, as [(code, message, is_warning)]: plain reads only, valid times."""
    spec = step.get("cache")
    if not isinstance(spec, dict):
        return []
    found = []
    for key in ("ttl", "stale"):
        if spec.get(key) is not None:
            try:
                _seconds(spec[key])
            except (InputError, ValueError):
                found.append(("bad-value", "cache.%s: %r is not a duration (30m, 6h) or seconds" % (key, spec[key]),
                              False))
    if spec.get("scope") == "store" and spec.get("ttl") is None:
        found.append(("missing-key", "cache.ttl: an answer kept in the state store needs a ttl", False))
    if spec.get("stale") is not None and spec.get("scope") != "store":
        found.append(("bad-value", "cache.stale: only with scope: store", False))
    if "async_job" in step:
        found.append(("bad-value", "cache: not on an async_job step (a report is asked for each time)", False))
    method = str((step.get("request") or {}).get("method") or "").upper() if isinstance(step.get("request"),
                                                                                      dict) else ""
    if method in _WRITE_METHODS:
        found.append(("bad-value", "cache: not on a %s request (it writes)" % method, False))
    if "request" not in step and ("service" in step or "method" in step):
        try:
            definition = components.load(connection.get("provider"))
        except components.ComponentLoadError:
            return found
        operation = definition.operation(step.get("service"), step.get("method"))
        if operation is not None and operation.kind != OperationKind.READ:
            found.append(("bad-value", "cache: %s.%s is a %s operation, not a read" % (
                step.get("service"), step.get("method"), operation.kind), False))
    return found


def cache_key(job_name, step, connection, scope, *, config=None, today=None):
    """
    (the key's hash, a label for logs and `state cache list`) of one call of a cached step: `connection` rendered
    (its credentials are hashed, never kept), and the call or the step's `key` rendered as the call is, with `config`,
    the partition `scope` and `today` (a bookmark's window is not part of it), so calls that ask for different things
    never share an answer. The label holds the rendered `key`: config values, never secrets.
    """
    spec = step["cache"]
    keyed = spec.get("key") not in (None, "")
    scopes = {"config": dict(config or {}), "partition": dict(scope or {}), "today": today, "window": {}}
    call = render(spec["key"] if keyed else {key: step.get(key) for key in _CALL_KEYS}, scopes)
    fingerprint = hashlib.sha256(json.dumps(connection, sort_keys=True, default=str).encode("utf-8")).hexdigest()
    digest = hashlib.sha256(json.dumps([job_name, step["name"], fingerprint, call, scope or {}], sort_keys=True,
                                       default=str).encode("utf-8")).hexdigest()
    what = str(call) if keyed else ".".join(str(step[key]) for key in ("service", "method") if step.get(key)) or str(
        (step.get("request") or {}).get("path") or "")
    return digest, " ".join(filter(None, [what, ",".join("%s=%s" % item for item in sorted((scope or {}).items()))]))


# * -------------------------------------------------
# * parts: records as compressed JSON lines
# * -------------------------------------------------

class _Parts:
    """Records gathered into parts, each handed to `emit(blob, count)` as soon as it is full."""

    def __init__(self, emit):
        self.emit, self.lines, self.size = emit, [], 0
        self.records = self.parts = self.stored = 0

    def add(self, record):
        line = json.dumps(record, default=str, separators=(",", ":"))
        self.lines.append(line)
        self.size += len(line) + 1
        self.records += 1
        if len(self.lines) >= PART_RECORDS or self.size >= PART_BYTES:
            self.flush()

    def flush(self):
        if self.lines:
            blob = zlib.compress("\n".join(self.lines).encode("utf-8"))
            self.emit(self.parts, blob, len(self.lines))
            self.parts, self.stored, self.lines, self.size = self.parts + 1, self.stored + len(blob), [], 0


def _records(blob):
    for line in zlib.decompress(bytes(blob)).decode("utf-8").split("\n"):
        yield json.loads(line)


# * -------------------------------------------------
# * session: this run of the job
# * -------------------------------------------------

@dataclass
class _SessionEntry:
    files: list = field(default_factory=list)
    records: int = 0
    expires: float | None = None
    fetched: float = 0.0              # time.monotonic() when stored


class SessionCaches:
    """The answers of one run of a job: files in its temporary folder, an index, and who is filling which key."""

    def __init__(self, folder):
        self.folder, self.entries, self.filling, self.lock = folder, {}, set(), threading.Lock()


@contextlib.contextmanager
def call_caches():
    """The run's session cache, for as long as the run lasts (its folder is removed after)."""
    caches = SessionCaches(tempfile.mkdtemp(prefix="streamwright-cache-"))
    token = _SESSION.set(caches)
    try:
        yield caches
    finally:
        _SESSION.reset(token)
        shutil.rmtree(caches.folder, ignore_errors=True)


class _SessionBackend:
    def __init__(self, caches, key, ttl):
        self.caches, self.key, self.ttl = caches, key, ttl

    def fresh(self):
        with self.caches.lock:
            entry = self.caches.entries.get(self.key)
        if entry is None or (entry.expires is not None and time.monotonic() >= entry.expires):
            return None
        return _Answer(entry.records, lambda: (blob for path in entry.files for blob in [_read(path)]),
                       time.monotonic() - entry.fetched)

    def stale(self):
        return None

    def claim(self):
        with self.caches.lock:
            if self.key in self.caches.filling:
                return None
            self.caches.filling.add(self.key)
        return _SessionFill(self)


def _read(path):
    with open(path, "rb") as stream:
        return stream.read()


class _SessionFill:
    def __init__(self, backend):
        self.backend, self.files = backend, []
        self.prefix = os.path.join(backend.caches.folder, "%s-%s" % (backend.key, uuid.uuid4().hex[:8]))

    def add(self, number, blob, count):
        path = "%s.%d" % (self.prefix, number)
        with open(path, "wb") as stream:
            stream.write(blob)
        self.files.append(path)

    def commit(self, parts):
        caches, ttl = self.backend.caches, self.backend.ttl
        with caches.lock:
            caches.entries[self.backend.key] = _SessionEntry(list(self.files), parts.records,
                                                             None if ttl is None else time.monotonic() + ttl,
                                                             time.monotonic())
            caches.filling.discard(self.backend.key)
        return True

    def abort(self):
        for path in self.files:
            with contextlib.suppress(OSError):
                os.remove(path)
        with self.backend.caches.lock:
            self.backend.caches.filling.discard(self.backend.key)


# * -------------------------------------------------
# * store: the job's state store (sw_cache, sw_cache_parts)
# * -------------------------------------------------

class _StoreBackend:
    def __init__(self, store, job_name, *, step, key, label, ttl, stale):
        self.store, self.job_name, self.step, self.key, self.label = store, job_name, step, key, label
        self.ttl, self.stale_seconds = ttl, stale or 0.0
        self.owner = uuid.uuid4().hex

    def _answer(self, entry):
        def blobs():
            for number in range(entry["part_count"]):
                blob = self.store.cache_part(self.job_name, self.key, entry["generation"], number)
                if blob is None:
                    raise CacheError("the cached answer of %s was replaced while it was read: run again" % self.label)
                yield blob
        return _Answer(entry["record_count"], blobs, age_since(entry["fetched_at"]))

    def fresh(self):
        entry = self.store.cache_entry(self.job_name, self.key, stale_seconds=self.stale_seconds)
        return self._answer(entry) if entry and entry["generation"] is not None and entry["fresh"] else None

    def stale(self):
        entry = self.store.cache_entry(self.job_name, self.key, stale_seconds=self.stale_seconds)
        return self._answer(entry) if entry and entry["generation"] is not None and entry["usable"] else None

    def claim(self):
        try:
            epoch = self.store.cache_claim(self.job_name, self.key, step=self.step, label=self.label,
                                           owner=self.owner, claim_seconds=CLAIM_SECONDS)
        except Exception:
            # DuckDB's optimistic writes: a run that claimed the key at the same time won (its claim holds now)
            entry = self.store.cache_entry(self.job_name, self.key)
            if entry is None or not entry["refreshing"]:
                raise
            return None
        return None if epoch is None else _StoreFill(self, epoch)


class _StoreFill:
    def __init__(self, backend, epoch):
        self.backend, self.epoch = backend, epoch

    def add(self, number, blob, count):
        backend = self.backend
        backend.store.cache_put_part(backend.job_name, backend.key, self.epoch, number, blob=blob, count=count,
                                     claim_seconds=CLAIM_SECONDS)

    def commit(self, parts):
        backend = self.backend
        return backend.store.cache_switch(backend.job_name, backend.key, self.epoch, ttl_seconds=backend.ttl,
                                          records=parts.records, parts=parts.parts, stored_bytes=parts.stored)

    def abort(self):
        backend = self.backend
        backend.store.cache_release(backend.job_name, backend.key, self.epoch)


@dataclass(frozen=True)
class _Answer:
    count: int
    blobs: object                       # () -> iterator of part blobs
    age: float | None = None            # seconds since it was stored

    def records(self):
        for blob in self.blobs():
            yield from _records(blob)


# * -------------------------------------------------
# * the records of a cached call
# * -------------------------------------------------

def _backend(spec, *, store, job_name, step, key, label):
    ttl = None if spec.get("ttl") is None else _seconds(spec["ttl"])
    if spec.get("scope") == "store":
        if store is None or not callable(getattr(store, "cache_claim", None)):
            raise CacheError("step %s: cache scope store needs the job's runtime.state" % step)
        return _StoreBackend(store, job_name, step=step, key=key, label=label, ttl=ttl,
                             stale=None if spec.get("stale") is None else _seconds(spec["stale"]))
    caches = _SESSION.get()
    return None if caches is None else _SessionBackend(caches, key, ttl)


def cached_records(step, scope, produce, *, job_name, connection, config, secrets, batch=None, store=None,
                   sleep=time.sleep):
    """
    The records of one call of a call step (its partition `scope`): produce() (a generator of records) unless the
    step's `cache` holds a fresh answer; produce()'s records are kept as they pass, once all of them have.
    `connection`: the step's declared connection, rendered with `config` and `secrets` for the key; `batch`: the job's
    batch (today, in its time zone); `store`: the job's state store. A run waits while another fills the answer: a
    session fill ends or gives its claim up, and a store claim lapses unless the refresh renews it.
    """
    spec = step.get("cache")
    backend = log = None
    if isinstance(spec, dict):
        key, label = cache_key(job_name, step, render(connection, {"config": config, "secrets": secrets}), scope,
                               config=config, today=batch_time(batch).get("today"))
        backend = _backend(spec, store=store, job_name=job_name, step=step["name"], key=key, label=label)
        log = CacheLog(step["name"], label, key, spec.get("scope") or "session")
    if backend is None:
        yield from produce()
        return
    waited, delay, noted = 0.0, 0.05, 0.0
    while True:
        answer = backend.fresh()
        if answer is not None:
            log.hit(answer)
            yield from answer.records()
            return
        fill = backend.claim()
        if fill is not None:
            break
        answer = backend.stale()
        if answer is not None:
            log.stale(answer)
            yield from answer.records()
            return
        if waited - noted >= _WAIT_NOTE_SECONDS:
            log.wait(waited)
            noted = waited
        sleep(delay)
        waited, delay = waited + delay, min(delay * 2, 2.0)
    log.miss()
    yield from _fill(fill, backend, produce, log)


def _fill(fill, backend, produce, log):
    parts = _Parts(fill.add)
    try:
        for record in produce():
            parts.add(record)
            yield record
        parts.flush()
    except Exception as exc:
        fill.abort()
        answer = backend.stale() if parts.records == 0 else None
        if answer is None:
            raise
        log.fallback(exc, answer)
        yield from answer.records()
        return
    except BaseException:                       # closed early or interrupted: those waiting take the claim over
        fill.abort()
        raise
    if fill.commit(parts):
        log.stored(parts)
    else:
        log.superseded()
