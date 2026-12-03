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
The files of the long-running commands, as tools see them: each one's JSON schema, guide and checks (those of
`streamwright validate`), of a file or of a text. serve.yaml is core's (`streamwright serve`); a plug-in adds its own
through the `streamwright.service_configs` entry point, a ServiceConfig (streamwright-console's console.yaml).
"""

import functools
import logging
import os
from collections.abc import Callable
from dataclasses import dataclass
from importlib.resources import files
from types import MappingProxyType

import yaml

from streamwright.core.http_service.config_files import included_files
from streamwright.core.jobs.fields import Field, json_schema_of
from streamwright.core.jobs.schema import DRAFT_7
from streamwright.core.runtime import plugins
from streamwright.core.runtime.issues import Issue
from streamwright.core.serve.check import validate_service, validate_service_text
from streamwright.core.serve.config import KIND as SERVE_KIND
from streamwright.core.serve.config import SERVE_FIELD
from streamwright.core.serve.entries import INCLUDED_FIELD as SERVE_INCLUDED_FIELD
from streamwright.core.validation.checker import ERROR, FILES_NOT_READ, WARNING
from streamwright.core.validation.marked_yaml import parse_yaml, read_file

__all__ = ["INSTALL_HINTS", "SERVE", "ServiceConfig", "included_by", "service_config_of", "service_configs",
           "service_kinds"]

LOG = logging.getLogger("streamwright.validation")
# the kinds a package not installed checks: `streamwright validate` names the package to install
INSTALL_HINTS = MappingProxyType({"console": "streamwright-console"})


@dataclass(frozen=True)
class ServiceConfig:
    """
    One of them: its command and `kind:` (`serve`), its file (`serve.yaml`), its Field trees and its checks; `package`
    holds its guide.md (default: streamwright.core.<name>).
    """

    name: str
    file: str
    title: str
    code: str                                             # its issues' code
    field: Field                                          # the file
    included: Field                                       # a file its `include` names
    check: Callable[[str, str], tuple[list, list]]        # (path, its text) -> (problems, warnings)
    check_text: Callable[[str], tuple[list, list]]        # text -> (problems, what it names but cannot read)
    package: str | None = None                            # holds its guide.md

    @property
    def file_names(self):
        """The names of the file in a folder: serve.yaml, serve.yml."""
        return (self.file, self.file.removesuffix(".yaml") + ".yml")

    def json_schema(self):
        """The draft 7 JSON schema of the file (an included file's under `definitions.included_file`)."""
        schema = {"$schema": DRAFT_7, "title": "StreamWright %s" % self.file,
                  "description": "%s. Generated from the rules `streamwright validate` checks it with; that also "
                                 "checks what a schema cannot: the files it names and how its entries fit together "
                                 "(secrets, principals, addresses)." % self.title}
        schema.update(json_schema_of(self.field))
        schema["definitions"] = {"included_file": json_schema_of(self.included)}
        return schema

    def guide(self):
        """Its markdown guide."""
        package = self.package or "streamwright.core.%s" % self.name
        return files(package).joinpath("guide.md").read_text(encoding="utf-8")

    def file_in(self, path):
        """The file `path` names: itself, or for a folder its serve.yaml or serve.yml (None: it has neither)."""
        if not os.path.isdir(path):
            return path
        return next((os.path.join(path, name) for name in self.file_names
                     if os.path.isfile(os.path.join(path, name))), None)

    def validate(self, path=None, *, text=None):
        """
        The issues of the file at `path` (a folder: the one file_in finds; `text`, when given, is its content), or
        with no `path` of a `text`. A text has no folder: what it names (included files, a serve.yaml's job
        manifests) is not read, and says so (`files-not-read` warnings, not failing --strict). An unreadable file
        or YAML is reported as `streamwright validate` reports any file's (unreadable-file, yaml-syntax).
        """
        if path is not None:
            file = self.file_in(path)
            if file is None:
                return [Issue(ERROR, "unreadable-file", "directory %r has no %s" % (
                    path, " or ".join(self.file_names)), path)]
            path = file
            if text is None:
                text, issues = read_file(path)
                if text is None:
                    return issues
        loader, _, issues = parse_yaml(text, path)
        if loader is None:
            return issues
        loader.dispose()
        if path is not None:
            (problems, warnings), unread = self.check(path, text), []
        else:
            (problems, unread), warnings = self.check_text(text), []
        return ([Issue(ERROR, self.code, message, path) for message in problems] +
                [Issue(WARNING, self.code, message, path) for message in warnings] +
                [Issue(WARNING, FILES_NOT_READ, message, path) for message in unread])


SERVE = ServiceConfig(
    name=SERVE_KIND, file="serve.yaml", code="serve-config",
    title="serve.yaml: the jobs `streamwright serve` runs over HTTP, who may call each and what a request may set",
    field=SERVE_FIELD, included=SERVE_INCLUDED_FIELD, check=validate_service, check_text=validate_service_text)


@functools.lru_cache(maxsize=1)
def service_configs():
    """serve.yaml's ServiceConfig, then those the installed plug-ins add (streamwright.service_configs)."""
    found = [SERVE]
    for entry in plugins.entries(plugins.SERVICE_CONFIGS):
        try:
            config = entry.load()
        except Exception as exc:                  # a broken plug-in: its files are unknown kinds, the rest checks
            LOG.warning("service config plug-in %s cannot be loaded: %s: %s", entry.name, type(exc).__name__, exc)
            continue
        if isinstance(config, ServiceConfig) and all(config.name != known.name for known in found):
            found.append(config)
    return tuple(found)


def service_kinds():
    """The `kind:` of each service config: serve, and those of the installed plug-ins (console)."""
    return tuple(config.name for config in service_configs())


def service_config_of(data):
    """The ServiceConfig a parsed YAML document declares with its `kind:` (serve, console), or None."""
    kind = data.get("kind") if isinstance(data, dict) else None
    return next((config for config in service_configs() if config.name == kind), None)


def included_by(path):
    """The files the serve.yaml or console.yaml at `path` includes (real paths); none when it is not one."""
    text, _ = read_file(path)
    try:
        data = yaml.safe_load(text) if text is not None else None
    except yaml.YAMLError:
        return set()
    if service_config_of(data) is None:
        return set()
    return {os.path.realpath(file) for file, _ in included_files(data.get("include"), os.path.abspath(path), [])}

