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
The names of a run's parts and its event lines: a lease owner's id, a batch's id, and the runner's events as log lines
(`completed: job_id=...`, on the `streamwright.jobs.runner` logger).
"""

import hashlib
import logging
import os
import socket
import uuid

from streamwright.core.runtime.logs import fields

__all__ = ["batch_id", "log_event", "owner_id", "run_owner"]

LOG = logging.getLogger("streamwright.jobs.runner")
_WARNING_EVENTS = frozenset({"batch_failed", "lease_held", "lease_lost", "stopped", "release_failed", "interrupted",
                             "retry", "abandoned"})


def log_event(event, **values):
    """A runner event as a log line: `completed: job_id=...`, with `event` and `job_id` as fields (JSON logs)."""
    detail = ", ".join("%s=%s" % (name, value) for name, value in values.items())
    LOG.log(logging.WARNING if event in _WARNING_EVENTS else logging.INFO, "%s%s", event,
            ": " + detail if detail else "", extra=fields(event=event, job_id=values.get("job_id")))


def owner_id():
    """A lease owner unique to this runner: host, process and a random part (two runs in one process differ)."""
    return "%s:%d:%s" % (socket.gethostname(), os.getpid(), uuid.uuid4().hex[:12])


def run_owner(run_id=None):
    """The lease owner of a run, all its passes: `<run id>/<host>:<pid>:<random>` (owner_id() without a run id)."""
    return "%s/%s" % (run_id, owner_id()) if run_id else owner_id()


def batch_id(job_name, scope, sequence):
    """A batch's id: `<job>-<sequence>`, with a short hash of the scope between them when there is one."""
    if not scope:
        return "%s-%08d" % (job_name, sequence)
    return "%s-%s-%08d" % (job_name, hashlib.sha256(scope.encode()).hexdigest()[:16], sequence)
