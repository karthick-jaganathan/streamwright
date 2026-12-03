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
serve.yaml (plan §5.2): the jobs a service exposes, who may call them and what they may set. Nothing is reachable
unless it is listed; the manifests are read, never written.

    kind: serve                               # what the file is (required)
    bind: 127.0.0.1:8080                      # a non-loopback address needs an `auth` section
    state:                                    # the run queue (sw_requests); optional on loopback: queue.db here
                                              # (under systemd: $STATE_DIRECTORY/queue.db)
      url: postgresql://sw:{{ secrets.state_password }}@pg:5432/streamwright?schema=sw   # or sqlite:///queue.db
      # or a connection, as a job declares one, and its schema:
      # connection: {provider: postgres, host: pg, port: 5432, database: streamwright, user: sw,
      #              password: "{{ secrets.state_password }}", sslmode: require}
      # schema: sw
    auth:
      api_keys:                               # SHA-256 hex digests of the keys, from the environment
        - {id: crm_prod, sha256_env: SW_KEY_CRM_PROD_SHA256, claims: {tenant: t1}}
      jwt: {issuer: https://idp.example.com, audience: streamwright, jwks_url: https://idp.example.com/jwks}
    docs: {enabled: true}                     # Swagger UI at /docs (default: off, /docs is 404)
    metrics: {enabled: true}                  # Prometheus metrics at /metrics (default: off)
    cors: {origins: [https://ui.example.com]} # browser pages of these origins may call the API (no wildcard)
    response: {inline_rows: 10000, ttl: 1h}   # response outputs: the most rows one may return (its max_rows), and
                                              # how long a finished run keeps them (a job entry may override)
    include: [networks/*.yaml]                # more job entries: files (or globs) holding only `jobs:`, paths in them
                                              # relative to each file; read once at start (serve and worker)
    jobs:
      conversions:
        manifest: jobs/conversions.yaml       # relative to serve.yaml
        principals: [crm_prod]                # an api_keys id grants that key; any other entry, that JWT `sub`
        set:                                  # only the exceptions: every other spec.config input is settable
          tenant_id: {from_claim: tenant}     #   bound from the caller's claim (a body value is an error)
          region: {value: eu}                 #   fixed
        payload: {max_bytes: 5MB}             # jobs with spec.input
        server_options: {allow_lookup_exec: true, fan_out_concurrency: 1}
        limits: {concurrency: 2, rate: {requests: 10, per: 1m}, timeout: 10m, wait_seconds: 30}
        on_busy: reject                       # a run of the same scope is active: 409 (reject) or wait behind it
        downloads: {outputs: [export], via: stream, expires: 15m, available_for: 24h}   # serve/downloads.py
"""

import os
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from streamwright.core.http_service.access import AUTH_FIELD, Access, Jwt, access_problems, api_keys_of, bind_address
from streamwright.core.http_service.config_files import read_yaml
from streamwright.core.http_service.state import (
    STATE_CONNECTION_FIELD,
    STATE_HINTS,
    STATE_SCHEMA_FIELD,
    StateSpec,
    state_spec,
)
from streamwright.core.jobs.fields import Field
from streamwright.core.serve.entries import (
    JOB_ENTRY_FIELD,
    KIND,
    RESPONSE_FIELD,
    JobEntry,
    ServiceError,
    job_entries,
    parse_size,
)

__all__ = ["DEFAULT_BIND", "KIND", "SERVE_FIELD", "JobEntry", "Service", "ServiceError", "load_service", "load_state",
           "parse_size"]

DEFAULT_BIND = "127.0.0.1:8080"
_ORIGIN = r"^https?://[A-Za-z0-9.-]+(:[0-9]{1,5})?$"

SERVE_FIELD = Field("object", fields={
    "kind": Field("string", required=True, enum=(KIND,), description="always %s: the file is a serve.yaml" % KIND,
                  hints={"console": "a console.yaml: `streamwright console` serves it"}),
    "bind": Field("string", description="host:port (default %s)" % DEFAULT_BIND),
    "state": Field("object", fields={
        "url": Field("string", description="a state database URL, as `state --url` takes one (sqlite:///queue.db is "
                                           "relative to serve.yaml); {{ secrets.NAME }} for credentials"),
        "connection": STATE_CONNECTION_FIELD,
        "schema": STATE_SCHEMA_FIELD},
        hints=STATE_HINTS,
        description="the run queue: url or connection (required unless bind is a loopback address: then queue.db "
                    "beside serve.yaml; under systemd, in $STATE_DIRECTORY)"),
    "auth": AUTH_FIELD,
    "docs": Field("object", fields={
        "enabled": Field("boolean", description="serve Swagger UI over the caller's API at /docs (default false)")},
        description="the API's Swagger UI page"),
    "metrics": Field("object", fields={
        "enabled": Field("boolean", description="serve Prometheus metrics at /metrics (default false)")},
        description="the Prometheus metrics endpoint"),
    "cors": Field("object", fields={
        "origins": Field("array", required=True, min_items=1, items=Field("string", pattern=_ORIGIN),
                         description="the origins (scheme://host[:port]) whose pages may call the API from a browser; "
                                     "no wildcard")},
        description="browser pages of other origins that may call the API"),
    "response": RESPONSE_FIELD,
    "include": Field("array", min_items=1, items=Field("string"),
                     description="files of more job entries: paths or globs relative to serve.yaml (e.g. "
                                 "networks/*.yaml), each holding only `jobs:`"),
    "jobs": Field("object", min_items=1, values=JOB_ENTRY_FIELD,
                  description="the jobs served, by name (with `include`, optional here)"),
}, discriminator="kind")
@dataclass(frozen=True)
class Service(Access):
    path: str
    host: str
    port: int
    state: StateSpec
    api_keys: tuple = ()
    jwt: Jwt | None = None
    jobs: Any = field(default_factory=lambda: MappingProxyType({}))
    docs: bool = False                           # Swagger UI at /docs
    metrics: bool = False                        # Prometheus metrics at /metrics
    cors_origins: tuple = ()                     # browser origins that may call the API


def load_state(path, environ=None):
    """The StateSpec of serve.yaml at `path` alone (`sw queue`: no API key or manifest is read); raises
    ServiceError."""
    problems = []
    state = state_spec(read_yaml(path, SERVE_FIELD, error=ServiceError).get("state"),
                       os.path.dirname(os.path.abspath(path)),
                   os.environ if environ is None else environ, problems)
    if problems:
        raise ServiceError(problems)
    return state


def load_service(path, environ=None, *, static=False, text=None):
    """
    The Service of serve.yaml at `path` (its jobs' manifests are checked by serve.rules); raises ServiceError.
    `static` (streamwright validate): what the environment gives - API key digests, secrets - is not required.
    `text`: serve.yaml's YAML, read as the file at `path`; with no `path`, nothing it names (included files) is read.
    """
    environ = os.environ if environ is None else environ
    data = read_yaml(path or "serve.yaml", SERVE_FIELD, text=text, error=ServiceError)
    problems, ignored = [], []
    env_problems = ignored if static else problems
    host, port = bind_address(data.get("bind", DEFAULT_BIND), problems)
    path = os.path.abspath(path) if path else None
    folder = os.path.dirname(path) if path else ""
    state = state_spec(data.get("state"), folder, environ, problems, env_problems)
    auth = data.get("auth") or {}
    jwt = Jwt(**auth["jwt"]) if auth.get("jwt") else None
    service = Service(path=path, host=host, port=port, state=state,
                      api_keys=api_keys_of(auth, environ, problems, env_problems), jwt=jwt,
                      jobs=job_entries(data, path, problems),
                      docs=bool((data.get("docs") or {}).get("enabled", False)),
                      metrics=bool((data.get("metrics") or {}).get("enabled", False)),
                      cors_origins=tuple((data.get("cors") or {}).get("origins") or ()))
    if not data.get("state") and not service.loopback:
        problems.append("state: required when bind (%s) is not a loopback address: the run queue of a service other "
                        "hosts reach is a database it names (state: {url: ...} or {connection: ...})" % host)
    problems.extend(access_problems(service, [(job.where, job.principals) for job in service.jobs.values()],
                                    file_name="serve.yaml", kind="service", what="job", who="callers"))
    if problems:
        raise ServiceError(problems)
    return service
