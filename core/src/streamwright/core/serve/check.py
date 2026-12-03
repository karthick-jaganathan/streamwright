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
`streamwright validate` of a serve.yaml: what can be checked without the service's environment - its structure, each
job entry (name, bindings, limits, principals) and each manifest it lists, through serve's own rules (what a request
may set, the SQL and path rules). The environment's values (API key digests, secrets) are the start's to check.
"""

import yaml

from streamwright.core.http_service.config_files import NOT_READ, unread_includes
from streamwright.core.serve.config import ServiceError, load_service
from streamwright.core.serve.rules import served_job

__all__ = ["validate_service", "validate_service_text"]


def validate_service(path, text=None):
    """The problems and warnings of serve.yaml at `path` (`text`: its content, when read): ([message], [message])."""
    try:
        service = load_service(path, environ={}, static=True, text=text)
    except ServiceError as exc:
        return list(exc.problems), []
    problems, warnings = [], []
    for entry in service.jobs.values():
        _, found, cautions = served_job(entry)
        problems.extend(found)
        warnings.extend(cautions)
    return problems, warnings


def validate_service_text(text):
    """
    The problems of serve.yaml's `text`, and what it names but no text can read (it has no folder: the files it
    includes, its jobs' manifests, whose checks are the file's): ([message], [message]).
    """
    try:
        service = load_service(None, environ={}, static=True, text=text)
    except ServiceError as exc:
        return list(exc.problems), []
    unread = unread_includes(yaml.safe_load(text))
    if service.jobs:
        unread.append("jobs: the manifests of %s: %s" % (", ".join(service.jobs), NOT_READ))
    return [], unread
