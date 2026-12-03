#!/usr/bin/env python
# /*************************************************************************
# * Copyright 2025 Karthick Jaganathan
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

"""Document preamble, shared state and the generic value checks of `kind: source`."""

import os
import re

import yaml

from streamwright.core.config import loader
from streamwright.core.runtime.text import suggest
from streamwright.core.sql.macros import NO_MACROS, check_macros
from streamwright.core.validation import vocabulary as spec
from streamwright.core.validation.checker import DURATION, ERROR, FILES_NOT_READ, Checker, describe
from streamwright.core.validation.job_parts import job_part_inputs, job_part_problems
from streamwright.core.validation.sections.stream_context import NAME, transform_steps

_MEMORY_LIMIT = re.compile(spec.MEMORY_LIMIT_PATTERN)


def _shown(value):
    """A value as a finding shows it: a scalar as written (0, '1024'), anything else by its kind."""
    return repr(value) if isinstance(value, (str, int, float)) else describe(value)


class DocumentSection(Checker):

    def __init__(self, filename, loader, options):
        super().__init__(filename, loader, options)
        self.inputs = {"config": {}, "secrets": {}}
        self.used_inputs = set()
        self.auth_provider = None
        self.auth_type = None
        self.auth_transport = None
        self.base_url = None
        self.http_paginator = None
        self.params_encoding = "plain"
        self.streams = []        # the source's streams
        self.stream_names = {}   # lowercase stream name -> index of the first stream with it
        self.export_owners = {}  # lowercase export name -> (export name, index of its stream)
        self.macros = NO_MACROS  # what its `macros:` files make (None: not read, see check_macros)

    # document ----------------------------------------------------------------

    def check_document(self, data):
        if not self.check_preamble(data):
            return
        if "version" in data and str(data["version"]) not in spec.SUPPORTED_VERSIONS:
            self.error("unsupported-version", ("version",), "`kind: source` has no version %r; omit `version` (it "
                       "defaults to the current format)" % (data["version"],), data, "version")
            return
        # `kind` may come from --kind for files that do not declare it
        required = [key for key in spec.REQUIRED_TOP_LEVEL_KEYS if key != "kind"]
        if self.folder is not None and "streams" not in data:
            required.remove("streams")
            self.error("missing-key", (), "a source folder needs a file for each stream in %s/" % os.path.join(
                self.folder, loader.STREAMS_FOLDER), data)
        self.require_keys(data, required, (), "a source")
        for key in data:
            if key not in spec.TOP_LEVEL_KEYS and not str(key).startswith(spec.EXTENSION_PREFIX):
                self.error("unknown-key", (key,), "unknown top-level key %r%s; use an `%s` prefix for custom keys "
                           "(e.g. to hold YAML anchors)" % (key, suggest(key, spec.TOP_LEVEL_KEYS),
                                                           spec.EXTENSION_PREFIX), data, key)
        if "name" in data:
            self.check_name(data["name"], ("name",), data, "name")
        if "description" in data:
            self._expect(isinstance(data["description"], str), "text", data["description"], ("description",),
                         container=data, key="description")
        self.check_spec(data)
        self.check_timezone(data)
        self.check_auth(data)
        self.check_http_defaults(data)
        self.check_export_defaults(data)
        self.check_macros(data)
        if "runtime" in data:
            self.check_runtime(data, ())
        self.check_job_parts(data)
        self.check_streams(data)
        streams = data.get("streams") if isinstance(data.get("streams"), list) else []
        queries = " ".join(step["select"] for stream in streams if isinstance(stream, dict)
                           for step in transform_steps(stream) or () if isinstance(step, dict)
                           and isinstance(step.get("select"), str))
        for section in spec.INPUT_SECTIONS:
            inputs = self.inputs[section]
            for name in inputs:
                if section == "config" and re.search(r"\b%s\b" % re.escape(name), queries):
                    continue  # read in a step's `select`: $name, or config->>'name'
                if (section, name) not in self.used_inputs:
                    self.warn("unused-input", ("spec", section, name), "%s input %r is declared but never used" % (
                        section, name), self.spec_section(data, section), name)
        if self.options.source_check is not None and not any(issue.severity == ERROR for issue in self.issues):
            self.options.source_check(self, data)  # e.g. the checks of installed connectors and query builders

    def spec_section(self, data, section):
        spec_block = data.get("spec")
        return spec_block.get(section) if isinstance(spec_block, dict) else None

    def check_runtime(self, container, path):
        """
        `runtime` of source.yaml or a stream: the DuckDB its streams' SQL runs in, `threads` (a whole number of at
        least 1) and `memory_limit` (a size DuckDB takes); source.yaml's `state` is checked with the job parts.
        """
        runtime = self.check_mapping(container["runtime"], spec.SOURCE_RUNTIME_KEYS, (*path, "runtime"),
                                     container=container, key="runtime", what="`runtime`")
        if runtime is None:
            return
        if "state" in runtime and path:
            self.error("unknown-key", (*path, "runtime", "state"), "a stream has no `runtime.state`: set it in "
                       "the source's `runtime` (source.yaml's in a folder), one store for all its streams' bookmarks",
                       runtime, "state")
        threads = runtime.get("threads")
        if "threads" in runtime and not (isinstance(threads, int) and not isinstance(threads, bool) and threads >= 1):
            self.error("bad-value", (*path, "runtime", "threads"), "`threads` is a whole number of at least 1, got "
                       "%s" % _shown(threads), runtime, "threads")
        limit = runtime.get("memory_limit")
        if "memory_limit" in runtime and not (isinstance(limit, str) and _MEMORY_LIMIT.match(limit.strip())):
            self.error("bad-value", (*path, "runtime", "memory_limit"), "`memory_limit` is a size such as 512MB, "
                       "4GB or 80%%, got %s" % _shown(limit), runtime, "memory_limit")

    def check_job_parts(self, data):
        """`connections`, spec.lookups with the inputs' `lookup:` and runtime.state: as a DuckDB job's."""
        for severity, code, path, message in job_part_problems(data):
            self._add(severity, code, path, message)
        self.used_inputs.update(job_part_inputs(data))

    def check_macros(self, data):
        """
        `macros:`, the .sql files of CREATE MACRO statements its steps call (core.sql.macros), relative to the
        source's folder: read and checked only when the source is (a text source has no folder: `files-not-read`, and
        its steps' SQL is not compiled).
        """
        if "macros" not in data:
            return
        paths = data["macros"]
        if not self._expect(isinstance(paths, list) and bool(paths) and all(
                isinstance(path, str) and path.strip() for path in paths), "a list of .sql files", paths, ("macros",),
                container=data, key="macros"):
            return
        if self.file is None:
            self.macros = None
            self.warn(FILES_NOT_READ, ("macros",), "a source given as text has no folder: its macro files are not "
                      "read, nor its steps' SQL compiled", data, "macros")
            return
        folder = os.path.dirname(os.path.abspath(self.file))
        self.macros, problems = check_macros(paths, folder)
        files = [os.path.normpath(os.path.join(folder, path)) for path in paths]
        for problem in problems:
            if problem.line is not None:
                mark = yaml.Mark(problem.file, 0, problem.line - 1, 0, None, None)
                self._add(ERROR, "bad-macro", (), problem.message, mark=mark, file=problem.file)
            elif problem.file in files:
                index = files.index(problem.file)
                self.error("bad-macro", ("macros", index), "%s: %s" % (paths[index], problem.message), paths, index)
            else:
                self.error("bad-macro", ("macros",), "%s: %s" % (problem.file, problem.message), data, "macros")

    def check_name(self, value, path, container, key):
        if self._expect(isinstance(value, str), "a name", value, path, container=container,
                        key=key) and not NAME.match(value):
            self.error("bad-value", path, "%r is not a valid name (letters, digits and _; not starting with a "
                       "digit)" % value, container, key)

    def check_duration(self, value, path, container, key):
        if not (isinstance(value, str) and DURATION.match(value)):
            self.error("bad-value", path, "expected a duration such as 15s, 30m, 1h or 7d, got %s" % describe(value),
                       container, key)

    def check_choice(self, value, choices, path, *, container, key, what):
        if isinstance(value, str) and value in choices:
            return True
        self.error("bad-value", path, "unknown %s %r%s; one of: %s" % (
            what, value, suggest(value, choices), ", ".join(str(c) for c in choices)), container, key)
        return False

    def check_strings(self, mapping, keys, path, expected="text"):
        for key in keys:
            if key in mapping:
                self._expect(isinstance(mapping[key], str), expected, mapping[key], (*path, key), container=mapping,
                             key=key)

    def check_mapping(self, value, allowed, path, *, container, key, what, required=()):
        """Expects a mapping with only `allowed` keys; returns it (or None)."""
        if not self._expect(isinstance(value, dict), "a mapping", value, path, container=container, key=key):
            return None
        self.require_keys(value, required, path, what)
        self.unknown_keys(value, allowed, path, ERROR, "%s does not support it" % what)
        return value
