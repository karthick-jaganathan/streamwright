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
The levels of runtime.fan_out, and how often a lookup runs: once per invocation, or once per item of the deepest
level it reads (its templates, tables, for_each, the lookups it takes rows from, or an input bound to one).
"""

import re
from types import MappingProxyType

from streamwright.core.jobs.refs import MOUSTACHE

__all__ = ["FAN_OUT_DEFAULTS", "MAX_FAN_OUT_LEVELS", "REFERENCE", "SECTIONS", "fan_out_levels", "fan_out_summary",
           "lookup_level", "references"]

FAN_OUT_DEFAULTS = MappingProxyType({"as": "account", "concurrency": 1, "on_failure": "continue", "on_empty": "fail"})
MAX_FAN_OUT_LEVELS = 3
REFERENCE = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z0-9_.\[\]]+)\s*$")    # {{ namespace.path }}
SECTIONS = ("config", "secrets")


def fan_out_levels(fan_out):
    """runtime.fan_out as its levels, outermost first, each with its defaults and without its nested `fan_out`."""
    levels = []
    while isinstance(fan_out, dict):
        levels.append(dict(FAN_OUT_DEFAULTS, **{key: value for key, value in fan_out.items() if key != "fan_out"}))
        fan_out = fan_out.get("fan_out")
    return levels


def fan_out_summary(levels):
    """The levels as a run's summary names them: {over, as[, fan_out: {over, as, ...}]}."""
    found = None
    for level in reversed(levels):
        found = {"over": level["over"], "as": level["as"], **({"fan_out": found} if found else {})}
    return found


def lookup_level(name, lookups, definitions, item_names, seen=()):
    """
    How often lookup `name` runs: 0, once per invocation; N, once per item of fan_out level N - the deepest item it
    reads: in its templates, tables or for_each, through the lookups it takes rows from, or an input bound to one.
    `definitions`: {config: ..., secrets: ...} of spec; `item_names`: the levels' `as`, outermost first.
    """
    if name in item_names:
        return item_names.index(name) + 1
    spec = lookups.get(name)
    if not isinstance(spec, dict) or name in seen:
        return 0
    sources = [*(spec.get("tables") or ()), *([spec["for_each"]] if spec.get("for_each") else ())]
    for namespace, path in references(spec):
        if namespace in item_names:
            sources.append(namespace)
        elif namespace in SECTIONS:
            definition = (definitions.get(namespace) or {}).get(re.split(r"[.\[]", path, maxsplit=1)[0])
            binding = definition.get("lookup") if isinstance(definition, dict) else None
            if isinstance(binding, dict) and binding.get("from"):
                sources.append(binding["from"])
    return max((lookup_level(source, lookups, definitions, item_names, (*seen, name)) for source in sources),
               default=0)


def references(node):
    """The (namespace, path) of every `{{ namespace.path }}` in `node`'s templates."""
    if isinstance(node, str):
        for text in MOUSTACHE.findall(node):
            hit = REFERENCE.match(text)
            if hit:
                yield hit.group(1), hit.group(2)
    elif isinstance(node, list):
        for item in node:
            yield from references(item)
    elif isinstance(node, dict):
        for value in node.values():
            yield from references(value)
