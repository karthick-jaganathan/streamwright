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
What a source run (`streamwright run SOURCE`) is given: the source as written, the selected streams, its config and
secrets (--config, --set, --secrets, STREAMWRIGHT_SECRET_*) with the values of the inputs bound to lookups, the state
it starts from (--state FILE) and the names of its files (--file-name).
"""

import json
import logging
import os

import yaml

from streamwright.core.config import loader
from streamwright.core.config.inputs import (
    InputError,
    read_config_file,
    read_values_file,
    resolve_inputs,
    secrets_from_env,
)
from streamwright.core.config.job_view import job_view
from streamwright.core.engine import sql
from streamwright.core.jobs.lookups import Lookups, has_lookups
from streamwright.core.outputs.output import FILE_FORMATS, FILE_NAME_OUTPUTS, export_files

__all__ = ["file_names", "given_config", "load_state", "looked_up", "provided_secrets", "resolve_config_and_secrets",
           "selection", "written_source"]

LOG = logging.getLogger("streamwright.source")


def written_source(path):
    """The source's source.yaml (or its one file) as written, before any check; {} when it cannot be read."""
    try:
        with open(loader.find_source(path).source_file, encoding="utf-8") as stream:
            found = yaml.safe_load(stream)
    except (loader.SourceFilesError, OSError, UnicodeDecodeError, ValueError, yaml.YAMLError):
        return {}
    return found if isinstance(found, dict) else {}


def load_state(path):
    if not path:
        return None
    if not os.path.exists(path):
        LOG.warning("state file %s does not exist; starting from each stream's `start`", path)
        return None
    with open(path, encoding="utf-8") as stream:
        state = json.load(stream)
    # accept a Singer STATE message as well as its value
    return state.get("value", state) if state.get("type") == "STATE" else state


def resolve_config_and_secrets(spec, provided_config, provided_secrets, today):
    """(config, secrets) resolved from the spec's declared inputs, reporting every section's problems together."""
    problems, values = [], {}
    config_names = tuple(spec.get("config") or ())
    for section, label, provided in (("config", "config", provided_config),
                                     ("secrets", "secret", provided_secrets)):
        try:
            values[section] = resolve_inputs(spec.get(section), provided, label, today=today,
                                             hide_values=section == "secrets",
                                             config_names=config_names if section == "secrets" else ())
        except InputError as exc:
            problems.append(str(exc))
    if problems:
        raise InputError("; ".join(problems))
    # secrets from files and Kubernetes mounts often end with a newline
    secrets = {k: v.strip() if isinstance(v, str) else v for k, v in values["secrets"].items()}
    return values["config"], secrets


def selection(args, source):
    """(provided config, selected streams or exports): --config file values under --set, --stream or the file's."""
    provided_config, file_streams = read_config_file(args.config) if args.config else ({}, None)
    provided_config.update(dict(args.set))
    selected = args.streams or file_streams
    names = [s["name"] for s in source["streams"]]
    exports = [export for stream in source["streams"] for export in sql.exports_of(stream)]
    unknown = [name for name in selected or () if name not in names and name not in exports]
    if unknown:
        raise InputError("unknown stream(s): %s (streams/exports: %s)" % (
            ", ".join(unknown), ", ".join(sorted(set(names) | set(exports)))))
    return provided_config, selected


def provided_secrets(args, spec, redact):
    provided = secrets_from_env(list((spec.get("secrets") or {}).keys()))
    if args.secrets:
        provided.update(read_values_file(args.secrets, warn=LOG.warning))
    for value in provided.values():
        redact.add(value)
    return provided


def given_config(args, source):
    """The config a run was given (--config, then --set) over its inputs' defaults; typed when they can be."""
    given = read_config_file(args.config)[0] if args.config else {}
    given.update(dict(args.set))
    declared = {name: definition for name, definition in ((source.get("spec") or {}).get("config") or {}).items()
                if isinstance(definition, dict)}
    try:
        return resolve_inputs({name: dict(definition, required=False) for name, definition in declared.items()},
                              given, "config")
    except InputError:
        return dict({name: definition.get("default") for name, definition in declared.items()}, **given)


def looked_up(args, source, config, secrets, *, base_dir, redact):
    """The given inputs plus the value of each input bound to a lookup (spec.lookups); a given value wins."""
    view = job_view(source)
    if not has_lookups(view):
        return config, secrets

    def enrol(value):                             # every looked-up secret is masked before anything connects
        if value not in (None, "") and not isinstance(value, bool):
            redact.add(value)

    lookups = Lookups(view, config, secrets, allow_exec=getattr(args, "allow_lookup_exec", False), enrol=enrol,
                      base_dir=base_dir, redact=redact)
    return lookups.inputs()


def file_names(args, source, plan, selected, values):
    """
    {export: path} of the exports that run and are named, or None: the run's --file-name, else the export's
    `file_name`, else the source's `export.file_name`. Names apply to the file outputs only: --file-name with another
    output is an error, a `file_name` in the YAML is not used there.
    """
    kind, _, directory = (args.output or "").partition(":")
    if kind not in FILE_FORMATS or not directory:
        if args.file_name is not None:
            raise InputError(FILE_NAME_OUTPUTS)
        return None
    default = (source.get("export") or {}).get("file_name") if isinstance(source.get("export"), dict) else None
    # the selected streams run with their `from_stream` parents, and all of them write their exports
    running = plan.closure(selected or [s["name"] for s in source["streams"]])
    templates = {}
    for name in running:
        stream = plan.streams[name].stream
        for export in sql.exports_of(stream):
            definition = stream["export"][export] if isinstance(stream["export"][export], dict) else {}
            template = args.file_name or definition.get("file_name") or default
            if template:
                templates[export] = template
    return export_files(templates, dict(values, format=kind), directory) if templates else None
