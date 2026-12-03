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

"""
Time zones: what a source's `timezone` and a job's `runtime.timezone` take (UTC by default): an IANA name, or exactly
`{{ config.NAME }}` of a declared string input. Checked (timezone_setting_problem), resolved to a name for a run
(resolve_timezone) and looked up (timezone_info).
"""

import re
import zoneinfo

from streamwright.core.config.inputs import InputError
from streamwright.core.runtime.text import suggest

__all__ = ["DEFAULT_TIMEZONE", "resolve_timezone", "timezone_info", "timezone_input", "timezone_problem",
           "timezone_setting_problem"]

DEFAULT_TIMEZONE = "UTC"
_CONFIG_REFERENCE = re.compile(r"^\{\{\s*config\.([A-Za-z_][A-Za-z0-9_]*)\s*\}\}$")


def timezone_info(name=None):
    """The ZoneInfo of an IANA name (None: UTC); ValueError when it is unknown."""
    try:
        return zoneinfo.ZoneInfo(name or DEFAULT_TIMEZONE)
    except (zoneinfo.ZoneInfoNotFoundError, ValueError, TypeError):
        raise ValueError("unknown time zone %r: use an IANA name such as UTC or Asia/Kolkata" % (name,)) from None


def timezone_problem(name):
    """Why `name` is not a time zone, or None."""
    try:
        timezone_info(name)
    except ValueError as exc:
        return str(exc)
    return None


def timezone_input(value):
    """The config input a time zone of exactly `{{ config.NAME }}` takes its value from (None: not one)."""
    match = _CONFIG_REFERENCE.match(value) if isinstance(value, str) else None
    return match.group(1) if match else None


def timezone_setting_problem(value, declared):
    """
    What is wrong with a `timezone` setting, as (code, message), or None: an IANA name, or exactly `{{ config.NAME }}`
    of a string input of `declared` (spec.config).
    """
    if not isinstance(value, str) or not value.strip():
        return "bad-value", "expected an IANA time zone such as UTC, or {{ config.NAME }}, got %r" % (value,)
    name = timezone_input(value)
    if name is None:
        if "{{" in value:
            return "bad-value", "a time zone is an IANA name or the whole {{ config.NAME }}, got %r" % (value,)
        problem = timezone_problem(value)
        return None if problem is None else ("bad-value", problem)
    declared = declared if isinstance(declared, dict) else {}
    if name not in declared:
        return "unknown-reference", "{{ config.%s }}: %r is not declared in spec.config%s" % (
            name, name, suggest(name, declared))
    kind = declared[name].get("type", "string") if isinstance(declared[name], dict) else "string"
    if kind != "string":
        return "bad-value", "config input %r is a %s: a time zone is a string input" % (name, kind)
    return None


def resolve_timezone(value, definitions, provided, where="timezone"):
    """
    The IANA name a `timezone` setting stands for: the name itself, or the value of the config input it names
    (`{{ config.NAME }}`: in `provided`, else its default); UTC without either. InputError otherwise.
    """
    name = timezone_input(value)
    if name is not None:
        if name not in (definitions or {}):
            raise InputError("%s: config input %r is not declared in spec.config" % (where, name))
        given, definition = (provided or {}).get(name), definitions[name]
        value = (definition.get("default") if isinstance(definition, dict) else None) if given is None else given
    if value is not None and not isinstance(value, str):
        raise InputError("%s: expected an IANA time zone name, got %r" % (where, value))
    problem = timezone_problem(value)
    if problem is not None:
        raise InputError("%s: %s" % (where, problem))
    return value or DEFAULT_TIMEZONE
