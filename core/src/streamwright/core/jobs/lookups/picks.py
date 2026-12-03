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
Explicit values for inputs that differ per fan-out item. An explicit value (--set, --config) for a spec.config input
bound to a fan-out item (`lookup: {from: <as>, field: COLUMN}`) does not override the input in every pass: it picks
that level's items whose column has the value (comma-separated text or a list: any of them), and each pass still
takes the input from its own item. A value for `<as>.COLUMN` picks by an item's column the same way, without an input
(the work's own shape, top-level fan_out). One value for any other input that differs per item (bound to a lookup that
runs per item, or a secret bound to an item) is refused: it would be every item's.
"""

import logging
import re
from dataclasses import dataclass, field

from streamwright.core.config.inputs import InputError, resolve_inputs
from streamwright.core.jobs.lookups.extract import LookupFailedError, LookupValueError, extract
from streamwright.core.jobs.lookups.levels import SECTIONS, fan_out_levels, lookup_level
from streamwright.core.runtime.logs import fields

__all__ = ["Pick", "pick_items", "split_picks"]

LOG = logging.getLogger("streamwright.lookups")


@dataclass(frozen=True)
class Pick:
    """A config input bound to a fan-out item, given explicitly: the items of `level` whose `column` is in `values`."""
    name: str
    level: int                          # its fan_out level, 0 the outermost
    column: str | None                  # the binding's field (None: the item itself, a list input's value)
    values: tuple
    definition: dict = field(default_factory=dict, compare=False)

    def matches(self, item):
        """Whether `item` (a row, or a list input's value) is picked: its column, typed as the input, is a value."""
        try:
            found = extract(item, self.column)
        except LookupValueError as exc:
            raise LookupFailedError("--set %s picks by %s: %s" % (self.name, self.column, exc)) from None
        try:
            return found is not None and _typed(self.name, self.definition, found) in self.values
        except InputError:
            return False                    # not a value the input takes: not one of the picked

    def describe(self):
        return "%s=%s" % (self.name, ",".join(map(str, self.values)))


def _typed(name, definition, value):
    return resolve_inputs({name: dict(definition, required=False, default=None)}, {name: value}, "config")[name]


def _mapping(node, key):
    found = node.get(key) if isinstance(node, dict) else None
    return found if isinstance(found, dict) else {}


def split_picks(job, config, secrets=None):
    """
    (picks, config): the Picks among the explicit `config` values, and `config` without them. InputError for a value
    that cannot pick, or for one value of another input that differs per fan-out item (`secrets`: their names only).
    """
    config = dict(config or {})
    spec, levels = _mapping(job, "spec"), fan_out_levels(_mapping(job, "runtime").get("fan_out") or None)
    if not levels:
        return (), config
    names, lookups = tuple(level["as"] for level in levels), _mapping(spec, "lookups")
    definitions = {section: _mapping(spec, section) for section in SECTIONS}
    given, picks = {"config": config, "secrets": dict(secrets or {})}, []
    for key in [key for key in config if "." in key and key.split(".", 1)[0] in names]:
        item, column = key.split(".", 1)                # <as>.COLUMN: picks by the item's column
        definition = {"type": "string", "lookup": {"from": item, "field": column}}
        picks.append(_pick(key, definition, config.pop(key), binding=definition["lookup"], depth=names.index(item),
                           level=levels[names.index(item)], lookups=lookups))
    for section in SECTIONS:
        for name, definition in definitions[section].items():
            binding = definition.get("lookup") if isinstance(definition, dict) else None
            if given[section].get(name) is None or not isinstance(binding, dict) or not binding.get("from"):
                continue
            level = lookup_level(binding["from"], lookups, definitions, names)
            if not level:
                continue                    # once per run: the explicit value wins
            item = names[level - 1]
            if section == "secrets":
                raise InputError("secret %r comes from each %s (lookup %s): one value given (--secrets or "
                                 "STREAMWRIGHT_SECRET_%s) would be every %s's" % (
                                     name, item, binding["from"], name.upper(), item))
            if binding["from"] != item:
                raise InputError("config %r comes from lookup %s, once per %s: one value given would be every %s's; "
                                 "to run some %ss, set an input bound to the %s (lookup: {from: %s, field: COLUMN})"
                                 % (name, binding["from"], item, item, item, item, item))
            picks.append(_pick(name, definition, config.pop(name), binding=binding, depth=level - 1,
                               level=levels[level - 1], lookups=lookups))
    return tuple(picks), config


def _pick(name, definition, raw, *, binding, depth, level, lookups):
    item, column = level["as"], binding.get("field") or None
    if definition.get("type") == "list":
        raise InputError("config %r is a list taken from each %s: it cannot pick %ss" % (name, item, item))
    source = _mapping(lookups, level["over"])
    head = re.split(r"[.\[]", column, maxsplit=1)[0] if column else None
    if head and (head in (source.get("transforms") or {}) or head in (source.get("secret_fields") or ())):
        raise InputError("config %r reads %s's %r, a secret or computed column: pick %ss by another column" % (
            name, item, head, item))
    parts = raw if isinstance(raw, (list, tuple)) else str(raw).split(",") if isinstance(raw, str) else [raw]
    parts = [part.strip() if isinstance(part, str) else part for part in parts]
    parts = [part for part in parts if part not in (None, "")]
    if not parts:
        raise InputError("config %r picks %ss: give at least one value" % (name, item))
    values = tuple(dict.fromkeys(_typed(name, definition, part) for part in parts))
    return Pick(name, depth, column, values, dict(definition))


def pick_items(items, picks, where):
    """The `items` (each with its `value`) every one of `picks` keeps, logged; `where` names the listing."""
    kept = [item for item in items if all(pick.matches(item.value) for pick in picks)]
    LOG.info("fan_out: %s: %d of %d item(s) picked by %s", where, len(kept), len(items),
             ", ".join(pick.describe() for pick in picks), extra=fields(event="fan_out_pick"))
    return kept
