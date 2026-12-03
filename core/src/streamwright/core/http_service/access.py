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
Who may reach a service: the address it binds, and its `auth` section (API keys by their SHA-256 digests, JWTs of one
issuer). A service off loopback must authenticate, and then each of its entries (a job, a client) lists who may reach
it. The checks of a caller are in streamwright.core.http_service.auth.
"""

import ipaddress
import re
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from streamwright.core.jobs.fields import Field

__all__ = ["AUTH_FIELD", "Access", "ApiKey", "Jwt", "access_problems", "api_keys_of", "bind_address"]

AUTH_FIELD = Field("object", fields={
    "api_keys": Field("array", items=Field("object", fields={
        "id": Field("string", required=True, pattern=r"^[A-Za-z0-9._-]{1,64}$"),
        "sha256_env": Field("string", required=True, description="the variable holding the key's SHA-256 (hex)"),
        "claims": Field("object", values=Field(("string", "integer", "boolean")),
                        description="the claims the key carries"),
    })),
    "jwt": Field("object", fields={
        "issuer": Field("string", required=True), "audience": Field("string", required=True),
        "jwks_url": Field("string", required=True, pattern=r"^https://"),
    }, description="JWT bearer tokens of this issuer and audience, checked with its keys (jwks_url)"),
}, description="who may call: API keys (their SHA-256 digests) and/or JWTs; required off loopback")


@dataclass(frozen=True)
class ApiKey:
    id: str
    sha256: str
    claims: Any


@dataclass(frozen=True)
class Jwt:
    issuer: str
    audience: str
    jwks_url: str


class Access:
    """A service's settings (host, api_keys, jwt) as access sees them: whether it authenticates, and on loopback."""

    @property
    def has_auth(self):
        return bool(self.api_keys) or self.jwt is not None

    @property
    def keys_only(self):
        """Only API keys sign in: every principal an entry lists is an api_keys id."""
        return bool(self.api_keys) and self.jwt is None

    @property
    def loopback(self):
        try:
            return ipaddress.ip_address(self.host).is_loopback
        except ValueError:
            return self.host == "localhost"


def bind_address(text, problems):
    """(host, port) of a `bind: host:port`."""
    host, separator, port = str(text).rpartition(":")
    if not separator or not port.isdigit() or not 0 < int(port) < 65536 or not host:
        problems.append("bind: expected host:port, got %r" % (text,))
        return "127.0.0.1", 8080
    return host.strip("[]"), int(port)


def _env(name, what, environ, problems):
    value = environ.get(name)
    if not value:
        problems.append("%s: the environment variable %s is not set" % (what, name))
    return value or ""


def api_keys_of(auth, environ, problems, env_problems):
    """The ApiKeys of an `auth` section, their digests from the environment (a missing one: `env_problems`)."""
    keys = []
    for index, key in enumerate(auth.get("api_keys") or ()):
        digest = _env(key["sha256_env"], "auth.api_keys[%d].sha256_env" % index, environ,
                      env_problems).strip().lower()
        if digest and not re.fullmatch(r"[0-9a-f]{64}", digest):
            env_problems.append("auth.api_keys[%d]: %s is not a SHA-256 hex digest (64 hex digits)" % (
                index, key["sha256_env"]))
        keys.append(ApiKey(key["id"], digest, MappingProxyType(dict(key.get("claims") or {}))))
    ids = [key.id for key in keys]
    problems.extend("auth.api_keys: the id %r is listed twice" % name for name in sorted({i for i in ids
                                                                                       if ids.count(i) > 1}))
    return tuple(keys)


def access_problems(service, entries, *, file_name, kind, what, who):
    """
    Who may reach `service` (an Access): off loopback it authenticates; with `auth`, each of its `entries` ([(where,
    principals)]) lists who may reach it, and with API keys alone, ids it has. `kind` names the service, `what` an
    entry and `who` its callers in messages (a service, a job, callers; a console, a client, users).
    """
    problems = []
    if not service.has_auth and not service.loopback:
        problems.append("bind: %s is not a loopback address, and %s has no `auth` section: a %s reachable from other "
                        "hosts must authenticate its %s" % (service.host, file_name, kind, who))
    known = {key.id for key in service.api_keys}
    for where, principals in entries:
        if service.has_auth and not principals:
            problems.append("%s.principals: required: %s has an `auth` section, and a %s is reachable only by the %s "
                            "it lists" % (where, file_name, what, who))
        elif service.keys_only:
            problems.extend("%s.principals: %r is not an api_keys id" % (where, principal)
                            for principal in principals if principal not in known)
    return problems
