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
The files of a service (serve.yaml, console.yaml): read and checked against their schema, the files their `include`
names (paths or globs relative to them), and the entries (jobs, clients) they and those files declare.
"""

import glob
import os

import yaml

from streamwright.core.config.reader import cannot_read, invalid_yaml
from streamwright.core.http_service.errors import ConfigError
from streamwright.core.jobs.fields import Field, check_field, path_text
from streamwright.core.validation.vocabulary import DURATION_PATTERN

__all__ = ["DURATION_FIELD", "NOT_READ", "declared_entries", "included_files", "read_yaml", "unread_includes"]

DURATION_FIELD = Field("string", pattern=DURATION_PATTERN, description="e.g. 30s, 10m, 2h")
NOT_READ = "not read: a text has no folder to find them in (validate the file by its path to check them)"


def read_yaml(path, schema, label="", *, text=None, error=ConfigError):
    """
    The YAML at `path` (or `text`, read as that file), checked against `schema`; messages start with `label` (an
    included file's name). Raises `error` (a ConfigError) with every problem.
    """
    try:
        if text is None:
            with open(path, encoding="utf-8") as stream:
                text = stream.read()
    except (OSError, UnicodeDecodeError) as exc:
        raise error([cannot_read(path, exc)]) from None
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise error([invalid_yaml(repr(path), exc)]) from None
    found = check_field(data, schema)
    if found:
        raise error(["%s: %s" % (": ".join(part for part in (label, path_text(where)) if part) or
                                 os.path.basename(path), message) for _, where, message in found])
    return data


def included_files(patterns, path, problems):
    """
    [(file, label)] of a file's `include`: each path or glob relative to the file at `path`, matches sorted, once. A
    text without a file (`path` None) has no folder to find them in: none.
    """
    if path is None:
        return []
    folder, files = os.path.dirname(path), []
    for pattern in patterns or ():
        full = os.path.join(folder, pattern)
        found = sorted(glob.glob(full)) if glob.has_magic(pattern) else [full] * os.path.isfile(full)
        found = [os.path.abspath(name) for name in found if os.path.abspath(name) != path]
        if not found:
            problems.append("include: %r matches no file" % pattern)
        files.extend(name for name in found if name not in files)
    return [(name, os.path.relpath(name, folder)) for name in files]


def unread_includes(data):
    """What a text's `include` names, which a text cannot read (it has no folder): [message], or none."""
    return ["include: %s: %s" % (", ".join(data["include"]), NOT_READ)] if data.get("include") else []


def declared_entries(data, key, path, included_field, problems, *, file_name):
    """
    [(name, entry, folder, label)] of a file's `key` (jobs, clients) and of each file its `include` names, the file's
    own first; a name (as text) declared twice is a problem, and its later entry is left out. `label`: the included
    file's name relative to the file, "" for the file's own; `file_name` names the file in messages.
    """
    found, sources = [], {}
    declared = [(data.get(key) or {}, os.path.dirname(path or ""), "")]
    for name, label in included_files(data.get("include"), path, problems):
        try:
            declared.append((read_yaml(name, included_field, label)[key], os.path.dirname(name), label))
        except ConfigError as exc:
            problems.extend(exc.problems)
    for entries, folder, label in declared:
        for key_of_yaml, entry in entries.items():
            name = str(key_of_yaml)                   # `1000000001:` is a number to YAML, a name here
            if name in sources:
                problems.append("%s.%s: declared in both %s and %s" % (key, name, sources[name] or file_name,
                                                                       label or file_name))
                continue
            sources[name] = label
            found.append((name, entry, folder, label))
    return found
