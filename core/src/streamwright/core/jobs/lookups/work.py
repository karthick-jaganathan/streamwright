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
The work as a manifest writes it (top-level `fan_out`), in the shape the engines read. `fan_out.lookups` run once per
run; `each` is a level of items (`as`, `over`: a lookup inline or by name, or a list input; key, concurrency, ...) with
the lookups it runs per item and the level below (`each`); a pass is an item of the innermost level. Steps,
connections, outputs and runtime settings read an item's columns as `{{ <as>.COLUMN }}`.

The translation: the lookups join spec.lookups (an inline `over` as `<as>_items`), the levels become runtime.fan_out,
and each `{{ <as>.COLUMN }}` outside the lookups becomes an input bound to the item (`<as>__COLUMN`; a secret when the
column is one of its lookup's secret_fields or transforms, so it is masked and never pinned). It runs once the
overlays are merged; a fan_out it cannot take is left as written, for validation to name why (work_problems).
"""

import copy
import re

from streamwright.core.jobs.lookups.levels import MAX_FAN_OUT_LEVELS, REFERENCE
from streamwright.core.jobs.refs import MOUSTACHE

__all__ = ["SCOPE_EXAMPLE", "SCOPE_MISSES", "as_written", "item_input", "translate_work", "work_problems"]

# what the checks (lookups.rules) say of the engines' shape, which as_written says in the work's own
SCOPE_EXAMPLE = "%(item)s:{{ config.ID }} with ID bound by lookup: {from: %(item)s, field: ...}"
SCOPE_MISSES = "names no input bound to %(item)s"
_OWN_WORDS = ((SCOPE_EXAMPLE, "%(item)s:{{ %(item)s.ID }}"), (SCOPE_MISSES, "does not name the %(item)s"))

_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LEVEL_KEYS = ("as", "over", "key", "concurrency", "concurrency_per", "on_failure", "on_empty", "lookups", "each")


def item_input(item, path):
    """The input an item's column (or a dot path in it) is read through: `<as>__<path>`."""
    return "%s__%s" % (item, re.sub(r"[^A-Za-z0-9_]", "_", path))


def _mapping(node, key):
    found = node.get(key) if isinstance(node, dict) else None
    return found if isinstance(found, dict) else {}


def _levels(work):
    levels, level = [], work.get("each")
    while isinstance(level, dict):
        levels.append(level)
        level = level.get("each")
    return levels


def _over_name(level):
    return "%s_items" % level["as"] if isinstance(level.get("over"), dict) else level.get("over")


def work_problems(job):
    """(path, message) of a top-level fan_out that cannot be translated (it is then left as written)."""
    work = job.get("fan_out") if isinstance(job, dict) else None
    if work is None:
        return []
    if not isinstance(work, dict):
        return [(("fan_out",), "fan_out must be a mapping: lookups (once per run) and each (a level of items)")]
    found = []
    if _mapping(job, "runtime").get("fan_out") is not None:
        found.append((("fan_out",), "fan_out and runtime.fan_out do not go together: write the work in fan_out"))
    if not isinstance(work.get("each"), dict):
        return [*found, (("fan_out", "each"), "fan_out needs each: {as, over}, the items a pass runs for")]
    spec = _mapping(job, "spec")
    taken = {name: ("spec", "lookups", name) for name in _mapping(spec, "lookups")}

    def claim(name, path):
        if name in taken:
            found.append((path, "lookup %r is also at %s: one name per lookup" % (name, ".".join(taken[name]))))
        taken.setdefault(name, path)

    for name in _mapping(work, "lookups"):
        claim(name, ("fan_out", "lookups", name))
    levels = _levels(work)
    if len(levels) > MAX_FAN_OUT_LEVELS:
        found.append((("fan_out",), "fan_out has %d levels: at most %d" % (len(levels), MAX_FAN_OUT_LEVELS)))
    for depth, level in enumerate(levels):
        where = ("fan_out", *("each",) * (depth + 1))
        found.extend(((*where, key), "unknown key %r (as, over, key, concurrency, concurrency_per, on_failure, "
                                      "on_empty, lookups, each)" % key) for key in level if key not in _LEVEL_KEYS)
        if not isinstance(level.get("as"), str) or not _NAME.match(level["as"]):
            found.append(((*where, "as"), "as must name the item: letters, digits and _ (e.g. account)"))
            continue
        over = level.get("over")
        if not (isinstance(over, dict) or (isinstance(over, str) and over)):
            found.append(((*where, "over"), "over must be a lookup (inline, or its name) or a list input"))
        elif isinstance(over, dict):
            claim(_over_name(level), (*where, "over"))
        for name in _mapping(level, "lookups"):
            claim(name, (*where, "lookups", name))
    return found


def _secret_columns(lookups, levels):
    """{as: the columns of its `over` that are secrets (secret_fields, transforms)}."""
    found = {}
    for level in levels:
        over = lookups.get(_over_name(level))
        over = over if isinstance(over, dict) else {}
        found[level["as"]] = set(over.get("secret_fields") or ()) | set(_mapping(over, "transforms"))
    return found


def _bind(spec, section, item, path):
    """The input of `section` an item's column is read through: `<as>__<path>`, numbered when the name is taken."""
    binding, base = {"type": "string", "lookup": {"from": item, "field": path}}, item_input(item, path)
    name, number = base, 1
    while any(name in (spec.get(other) or {}) for other in ("config", "secrets")) and (
            spec.get(section) or {}).get(name) != binding:
        number += 1
        name = "%s_%d" % (base, number)
    spec.setdefault(section, {})[name] = binding
    return name


def translate_work(job):
    """`job` with its top-level fan_out in the engines' shape (a copy); `job` itself without one, or with one that
    cannot be translated (work_problems)."""
    if not isinstance(job, dict) or "fan_out" not in job or work_problems(job):
        return job
    job = copy.deepcopy(job)
    work = job.pop("fan_out")
    spec = job["spec"] = dict(_mapping(job, "spec"))
    lookups = spec["lookups"] = {**_mapping(spec, "lookups"), **_mapping(work, "lookups")}
    levels, nested = _levels(work), None
    for level in levels:                             # every lookup first: an inner over may name an outer one's
        if isinstance(level["over"], dict):
            lookups[_over_name(level)] = level["over"]
        lookups.update(_mapping(level, "lookups"))
    for level in reversed(levels):
        entry = {key: value for key, value in level.items() if key not in ("over", "lookups", "each")}
        nested = dict(entry, over=_over_name(level), **({"fan_out": nested} if nested else {}))
    job["runtime"] = dict(_mapping(job, "runtime"), fan_out=nested)
    secret, names = _secret_columns(lookups, levels), {}

    def reference(match):
        hit = REFERENCE.match(match.group(1))
        if not hit or hit.group(1) not in secret:
            return match.group(0)
        item, path = hit.groups()
        section = "secrets" if re.split(r"[.\[]", path, maxsplit=1)[0] in secret[item] else "config"
        if (item, path) not in names:
            names[(item, path)] = _bind(spec, section, item, path)
        return "{{ %s.%s }}" % (section, names[(item, path)])

    def rewrite(node):
        if isinstance(node, str):
            return MOUSTACHE.sub(reference, node)
        if isinstance(node, list):
            return [rewrite(value) for value in node]
        if isinstance(node, dict):
            return {key: value if node is job["runtime"] and key == "fan_out" else rewrite(value)
                    for key, value in node.items()}
        return node

    for section in ("steps", "outputs", "connections", "runtime"):
        if section in job:
            job[section] = rewrite(job[section])
    return job


def as_written(job, done):
    """
    A function (path, message) -> (path, message) that tells a problem found in `done`, the translation of `job`, as
    `job` is written: spec.lookups.NAME is fan_out.lookups.NAME (or a level's), runtime.fan_out.fan_out is
    fan_out.each.each, lookup '<as>_items' (a level's inline over) is <as>'s over, the input config.<as>__COLUMN is
    <as>.COLUMN. The identity for a job without a top-level fan_out.
    """
    work = job.get("fan_out") if isinstance(job, dict) else None
    if not isinstance(work, dict) or work_problems(job):
        return lambda path, message: (path, message)
    moved = {("spec", "lookups", name): ("fan_out", "lookups", name) for name in _mapping(work, "lookups")}
    words = {"runtime.fan_out": "fan_out"}
    for depth, level in enumerate(_levels(work)):
        where = ("fan_out", *("each",) * (depth + 1))
        moved[("runtime", *("fan_out",) * (depth + 1))] = where
        moved.update({("spec", "lookups", name): (*where, "lookups", name) for name in _mapping(level, "lookups")})
        if isinstance(level["over"], dict):
            moved[("spec", "lookups", _over_name(level))] = (*where, "over")
            words.update(dict.fromkeys(("lookup %r" % _over_name(level), "%r" % _over_name(level)),
                                       "%s's over" % level["as"]))
        words.update({text % {"item": level["as"]}: own % {"item": level["as"]} for text, own in _OWN_WORDS})
    written = _mapping(job, "spec")
    for section in ("config", "secrets"):
        for name, binding in _mapping(_mapping(done, "spec"), section).items():
            source = _mapping(binding, "lookup")
            if name not in _mapping(written, section) and source.get("from") and source.get("field"):
                column = "%s.%s" % (source["from"], source["field"])
                words.update({"%s.%s" % (section, name): column, name: column})
    found = re.compile(r"(?<![A-Za-z0-9_])(%s)(?![A-Za-z0-9_])" % "|".join(
        re.escape(text) for text in sorted(words, key=len, reverse=True)))

    def told(path, message):
        parts = tuple(path.split(".")) if path else ()
        size = next((size for size in range(len(parts), 0, -1) if parts[:size] in moved), 0)
        if size:
            parts = (*moved[parts[:size]], *parts[size:])
        return ".".join(parts), found.sub(lambda hit: words[hit.group(1)], message)

    return told
