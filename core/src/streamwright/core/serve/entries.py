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
The job entries of serve.yaml, and of the files it `include`s: what each served job is (its manifest, callers, bindings,
limits, responses, downloads), parsed and checked. A file of job entries holds only `jobs:`; its paths are relative to
it, and its errors start with its name.
"""

import os
import re
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from streamwright.core.config.inputs import InputError, parse_duration, parse_size
from streamwright.core.http_service.config_files import DURATION_FIELD, declared_entries
from streamwright.core.http_service.errors import ConfigError
from streamwright.core.jobs.fields import Field
from streamwright.core.serve.downloads import DEFAULT_AVAILABLE_FOR, DEFAULT_EXPIRES, DOWNLOADS_FIELD, Downloads
from streamwright.core.validation.vocabulary import DURATION_PATTERN

__all__ = ["INCLUDED_FIELD", "JOB_ENTRY_FIELD", "JOB_NAME", "KIND", "RESPONSE_FIELD", "SERVER_OPTIONS", "JobEntry",
           "ServiceError", "job_entries", "parse_size"]

KIND = "serve"                                   # serve.yaml's `kind:`
ON_BUSY = ("reject", "queue")
# the run options a service fixes for a job (the operator's CLI flags; never a caller's)
SERVER_OPTIONS = MappingProxyType({
    "allow_lookup_exec": Field("boolean", description="command and function lookups may run (--allow-lookup-exec)"),
    "fan_out_concurrency": Field("integer", minimum=1, description="fan-out items run at once (the outermost level)"),
    "fan_out_on_failure": Field("string", enum=("continue", "stop"), description="after a failed fan-out item (every "
                                                                                 "level)"),
    "failed_job_policy": Field("string", enum=("abandon", "retry", "block"), description="a failed batch of the "
                                                                                         "scope: what the run does"),
    "max_job_attempts": Field("integer", minimum=1, description="starts of a failed batch, in all"),
    "state_lock_policy": Field("string", enum=("fail", "wait", "prune"), description="a held lock item"),
    "state_lock_timeout": Field("string", description="how long `wait` waits, e.g. 5m"),
    "allowed_connectors": Field("array", items=Field("string"), description="only these connectors (allow-list)"),
    "apply_state_migrations": Field("boolean", description="the run applies pending state migrations"),
})
_SIZE = Field(("integer", "string"), description="bytes, or text like 512KB, 5MB")
RESPONSE_FIELD = Field("object", fields={
    "inline_rows": Field("integer", minimum=1, description="the most rows a response output may return (its max_rows "
                                                           "may not exceed it; default %d)" % 10000),
    "ttl": Field("string", pattern=DURATION_PATTERN, description="how long a finished run keeps its response rows "
                                                                  "(default 1h); then they are cleared")},
    description="response outputs: how many rows a run may return, and how long they are kept")

JOB_ENTRY_FIELD = Field("object", fields={
    "manifest": Field("string", required=True, description="the job manifest, relative to the file naming it"),
    "principals": Field("array", min_items=1, items=Field("string"),
                        description="who may call the job (required with `auth`; without it, the one caller may)"),
    "set": Field("object", values=Field("object", fields={
        "from_claim": Field("string", description="bound from this claim of the caller"),
        "value": Field(description="a fixed value")})),
    "payload": Field("object", fields={"max_bytes": _SIZE}),
    "server_options": Field("object", fields=dict(SERVER_OPTIONS)),
    "limits": Field("object", fields={
        "concurrency": Field("integer", minimum=1, description="runs of the job at once (all workers)"),
        "rate": Field("object", fields={"requests": Field("integer", required=True, minimum=1),
                                        "per": Field("string", required=True, pattern=DURATION_PATTERN)}),
        "timeout": DURATION_FIELD, "wait_seconds": Field("integer", minimum=0)}),
    "on_busy": Field("string", enum=ON_BUSY),
    "response": RESPONSE_FIELD,
    "downloads": DOWNLOADS_FIELD,
})
INCLUDED_FIELD = Field("object", fields={
    "kind": Field("string", enum=(KIND,), description="optional: with it, the file is a serve.yaml of its own too"),
    "jobs": Field("object", required=True, min_items=1, values=JOB_ENTRY_FIELD)},
    description="a file serve.yaml's `include` names: only `jobs:`, its manifest paths relative to it")
JOB_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")    # e.g. google_ads.campaigns.get
DEFAULT_WAIT_SECONDS = 30
DEFAULT_TIMEOUT_SECONDS = 3600
DEFAULT_INLINE_ROWS = 10000
DEFAULT_RESPONSE_TTL = "1h"


class ServiceError(ConfigError):
    """serve.yaml cannot be used: every problem, one per line."""


@dataclass(frozen=True)
class JobEntry:
    name: str
    manifest: str
    principals: tuple
    bound: Any                                   # {input: ("claim", name) | ("value", value)}
    payload_max_bytes: int | None
    server_options: Any
    concurrency: int | None
    rate: tuple | None                           # (requests, seconds)
    timeout_seconds: int
    wait_seconds: int
    on_busy: str
    source: str = ""                             # the included file declaring it (relative to serve.yaml), or ""
    inline_rows: int = DEFAULT_INLINE_ROWS       # the most rows a response output may return
    response_ttl_seconds: int = 3600             # a finished run keeps its response rows this long
    downloads: Downloads | None = None           # the file outputs a caller may download

    @property
    def where(self):
        """The entry in messages: `jobs.NAME`, after its file when an included file declares it."""
        return "%sjobs.%s" % ("%s: " % self.source if self.source else "", self.name)


def _job(name, entry, folder, problems, *, source="", response=None):
    where = "%sjobs.%s" % ("%s: " % source if source else "", name)
    if not JOB_NAME.match(str(name)):
        problems.append("%s: a job name is its URL segment (/v1/jobs/NAME): 1-128 of letters, digits and _ . -, "
                        "starting with a letter or digit" % where)
    bound = {}
    for input_name, binding in (entry.get("set") or {}).items():
        kinds = [key for key in ("from_claim", "value") if key in binding]
        if len(kinds) != 1:
            problems.append("%s.set.%s: give exactly one of from_claim or value" % (where, input_name))
            continue
        bound[input_name] = ("claim", binding["from_claim"]) if kinds == ["from_claim"] else ("value", binding["value"])
    limits = entry.get("limits") or {}
    response = {**(response or {}), **(entry.get("response") or {})}
    try:
        timeout = int(parse_duration(limits["timeout"]).total_seconds()) if "timeout" in limits \
            else DEFAULT_TIMEOUT_SECONDS
        rate = limits.get("rate")
        rate = (int(rate["requests"]), int(parse_duration(rate["per"]).total_seconds())) if rate else None
        max_bytes = (entry.get("payload") or {}).get("max_bytes")
        max_bytes = parse_size(max_bytes) if max_bytes is not None else None
        response_ttl = int(parse_duration(response.get("ttl", DEFAULT_RESPONSE_TTL)).total_seconds())
        downloads = _downloads(entry.get("downloads"))
    except InputError as exc:
        problems.append("%s: %s" % (where, exc))
        timeout, rate, max_bytes, response_ttl, downloads = DEFAULT_TIMEOUT_SECONDS, None, None, 3600, None
    return JobEntry(
        name=name, manifest=os.path.normpath(os.path.join(folder, entry["manifest"])),
        principals=tuple(entry.get("principals") or ()), bound=MappingProxyType(bound), payload_max_bytes=max_bytes,
        server_options=MappingProxyType(dict(entry.get("server_options") or {})),
        concurrency=limits.get("concurrency"), rate=rate, timeout_seconds=timeout,
        wait_seconds=int(limits.get("wait_seconds", DEFAULT_WAIT_SECONDS)), on_busy=entry.get("on_busy", "reject"),
        source=source, inline_rows=int(response.get("inline_rows", DEFAULT_INLINE_ROWS)),
        response_ttl_seconds=response_ttl, downloads=downloads)


def _downloads(entry):
    if not entry:
        return None
    return Downloads(tuple(entry["outputs"]), entry.get("via", "stream"),
                     int(parse_duration(entry.get("expires", DEFAULT_EXPIRES)).total_seconds()),
                     int(parse_duration(entry.get("available_for", DEFAULT_AVAILABLE_FOR)).total_seconds()))


def job_entries(data, path, problems):
    """
    Every job entry: serve.yaml's, then each included file's; a name declared twice is a problem. Without a `path` (a
    text), the manifests stay relative and nothing is included.
    """
    jobs = {}
    for name, entry, folder, label in declared_entries(data, "jobs", path, INCLUDED_FIELD, problems,
                                                       file_name="serve.yaml"):
        jobs[name] = _job(name, entry, folder, problems, source=label, response=data.get("response"))
    if not jobs and not problems and not data.get("include"):      # the included files hold them (or a problem)
        problems.append("jobs: no job is served: list them under `jobs` or in files named by `include`")
    return MappingProxyType(jobs)


