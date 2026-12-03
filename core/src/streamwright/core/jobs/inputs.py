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
Config and secret values for a job run, through core's input handling (`streamwright.core.config.inputs`).

`spec.config` and `spec.secrets` entries are typed definitions (`type`, `items`, `required`, `default`,
`description`), as in a source: values are coerced to their type, required inputs must have a value and names that
are not declared are rejected. Relative dates (`today`, `-1d`) are days in the job's runtime.timezone (UTC by
default). Every engine and the MCP server use these functions, so a manifest and its flags give the same values
everywhere.
"""

import datetime

from streamwright.core.config.inputs import (
    InputError,
    read_config_file,
    read_values_file,
    resolve_inputs,
    secrets_from_env,
)
from streamwright.core.config.timezones import DEFAULT_TIMEZONE, resolve_timezone, timezone_info
from streamwright.core.jobs.fields import Field

__all__ = [
    "TIMEZONE_FIELD",
    "InputError",
    "declared_inputs",
    "effective_config",
    "job_inputs",
    "job_timezone",
    "job_today",
    "parse_set",
    "read_config_values",
    "secret_values",
]


def parse_set(items):
    """
    `--set NAME=VALUE` items (or (name, value) pairs, as the shared --set option parses them) as a mapping; raises
    InputError for an item without `=` or a name.
    """
    values = {}
    for item in items or ():
        if isinstance(item, tuple):
            values[item[0]] = item[1]
            continue
        name, separator, value = str(item).partition("=")
        name = name.strip()
        if not separator or not name:
            raise InputError("--set expects NAME=VALUE, got %r" % item)
        values[name] = value.strip()
    return values


def read_config_values(path):
    """The `config:` values of a --config file; a job runs all its steps, so `streams` is rejected."""
    values, streams = read_config_file(path)
    if streams is not None:
        raise InputError("%r: `streams` does not apply to a job (a job runs all its steps)" % path)
    return values


def declared_inputs(job, section):
    """The definitions of spec.<section> (config or secrets); raises InputError when they are not mappings."""
    spec = job.get("spec") or {}
    if not isinstance(spec, dict):
        raise InputError("spec must be a mapping")
    definitions = spec.get(section) or {}
    if not isinstance(definitions, dict):
        raise InputError("spec.%s must be a mapping of input names to definitions" % section)
    for name, definition in definitions.items():
        if definition is not None and not isinstance(definition, dict):
            raise InputError("spec.%s.%s must be a mapping (type, required, default, ...)" % (section, name))
    return definitions


TIMEZONE_FIELD = Field("string", default=DEFAULT_TIMEZONE,
                       description="the time zone of relative dates (config today, -1d), of read paths' {today}, "
                                   "{day} and {hour}, of output file names and of the SQL session's current_date: an "
                                   "IANA name such as Asia/Kolkata, or {{ config.NAME }} of a string input (a "
                                   "fan_out pass's own, e.g. bound to its account)")


def job_timezone(job, config=None):
    """
    The job's runtime.timezone (UTC by default). `{{ config.NAME }}` takes the input's value from `config` (the run's
    or pass's values), else its default.
    """
    runtime = job.get("runtime") if isinstance(job.get("runtime"), dict) else {}
    return resolve_timezone(runtime.get("timezone"), declared_inputs(job, "config"), config, "runtime.timezone")


def job_today(job, now=None, config=None):
    """Today in the job's time zone (job_timezone with `config`): the day `today` and `-1d` count from."""
    here = timezone_info(job_timezone(job, config))
    return (now or datetime.datetime.now(datetime.UTC)).astimezone(here).date()


def effective_config(job, provided=None):
    """spec.config resolved with the `provided` values: defaults, required checks, types, unknown names."""
    provided = dict(provided or {})
    return resolve_inputs(declared_inputs(job, "config"), provided, "config", today=job_today(job, config=provided))


def secret_values(job, provided=None, environ=None):
    """
    spec.secrets resolved from `provided` values (a --secrets file) and STREAMWRIGHT_SECRET_<NAME> variables (a
    provided value wins). Messages never include values.
    """
    declared = declared_inputs(job, "secrets")
    values = dict(provided or {})
    for name, value in secrets_from_env(list(declared), environ).items():
        values.setdefault(name, value)
    return resolve_inputs(declared, values, "secrets", today=job_today(job), hide_values=True,
                          config_names=tuple(declared_inputs(job, "config")))


def job_inputs(job, config_file=None, set_items=(), secrets_file=None, *, environ=None, warn=None):
    """(config, secrets) for a run: --config FILE, --set items, --secrets FILE and the environment."""
    provided = read_config_values(config_file) if config_file else {}
    provided.update(parse_set(set_items))
    secrets = read_values_file(secrets_file, warn) if secrets_file else {}
    return effective_config(job, provided), secret_values(job, secrets, environ)
