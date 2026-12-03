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
spec.lookups resolved for a run, shared by every engine.

An input bound to a lookup (`lookup: {from, field}` in spec.config / spec.secrets) gets its value from it unless the
value is given explicitly (--set, --config, --secrets, STREAMWRIGHT_SECRET_*): explicit values win, and a lookup
nothing needs never runs. For an input bound to a fan-out item an explicit value picks that level's items instead
(lookups.picks). Lookup templates read `{{ config.NAME }}`, `{{ secrets.NAME }}` (explicit, defaults, or
from other lookups: the order follows the references; a cycle is an error) and, per pass, `{{ <as>.COLUMN }}`.

runtime.fan_out runs the job once per item of `over` (a `rows: many` lookup, or a list input): a pass. A level may
hold a `fan_out` of its own: its `over` is listed once per item of the level above (feeds per account), and a pass is
one item of the innermost level. A lookup runs once per item of the deepest level it reads (its templates, tables,
for_each, the lookups and the lookup-bound inputs it reads), or once per invocation when it reads none; its value (or
its failure) is kept for that item's passes, fetched by the first that needs it. Every value bound to a secret, every
`secret_fields` column and every transform input and output is masked (`enrol`) before anything connects.
"""

import copy
import logging
import threading
import time
from dataclasses import dataclass

from streamwright.core.config.inputs import resolve_inputs
from streamwright.core.jobs.inputs import job_timezone, job_today
from streamwright.core.jobs.lookups.extract import LookupValueError, extract, text_value
from streamwright.core.jobs.lookups.levels import (
    FAN_OUT_DEFAULTS,
    MAX_FAN_OUT_LEVELS,
    REFERENCE,
    SECTIONS,
    fan_out_levels,
    fan_out_summary,
    lookup_level,
)
from streamwright.core.jobs.lookups.picks import pick_items, split_picks
from streamwright.core.jobs.lookups.providers import LookupFailedError, fetch, transform_row
from streamwright.core.jobs.refs import MOUSTACHE
from streamwright.core.runtime.logs import fields
from streamwright.core.runtime.logs.context import log_context

__all__ = ["FAN_OUT_DEFAULTS", "MAX_FAN_OUT_LEVELS", "Lookups", "describe_chain", "fan_out_levels", "fan_out_summary",
           "has_lookups", "item_context", "lookup_level", "lookup_optional"]

LOG = logging.getLogger("streamwright.lookups")
_ROW = "\0row"                                  # a scope's transformed item row (never a lookup's name)


def has_lookups(job):
    """Whether the job declares spec.lookups or runtime.fan_out."""
    return bool(((job.get("spec") or {}).get("lookups")) or ((job.get("runtime") or {}).get("fan_out")))


def lookup_optional(job):
    """A copy of the job whose lookup-bound inputs are not required (state actions, offline checks)."""
    copied = copy.deepcopy(job)
    for section in SECTIONS:
        for definition in ((copied.get("spec") or {}).get(section) or {}).values():
            if isinstance(definition, dict) and definition.get("lookup"):
                definition["required"] = False
    return copied


@dataclass
class _Item:
    label: str
    value: object
    source: str | None          # the lookup whose rows these are (its transforms apply per row)
    name: str = ""              # its level's `as`
    key: tuple = ()             # unique in the run: its outer items' positions and its own


class _Scope:
    """The lookups of the invocation or of one item: each fetched once, by the first pass that needs it."""

    def __init__(self):
        self.lock = threading.RLock()
        self.values, self.errors = {}, {}


class Lookups:
    """The lookup-bound inputs of a job: per invocation (`inputs()`) or per fan-out item (`inputs(item)`)."""

    def __init__(self, job, config=None, secrets=None, *, allow_exec=False, enrol=None, base_dir=None, redact=None,
                 row_values=True):
        """
        `config`, `secrets`: the explicit values; `enrol(value)` masks a secret value; `redact` (text -> text) and
        `row_values` (False: counts only) shape a sql lookup's `log:` lines.
        """
        self.job, self.base_dir, self.allow_exec = job, base_dir, allow_exec
        self.redact, self.row_values = redact or str, row_values
        spec = job.get("spec") or {}
        self.lookups = spec.get("lookups") or {}
        self.definitions = {section: spec.get(section) or {} for section in SECTIONS}
        self.levels = fan_out_levels((job.get("runtime") or {}).get("fan_out"))
        self.picks, config = split_picks(job, config, secrets)    # explicit values that pick items
        self.explicit = {"config": config, "secrets": dict(secrets or {})}
        self.fan_out = self.levels[0] if self.levels else None          # the outermost level
        self.item_names = tuple(level["as"] for level in self.levels)
        self._enrol = enrol or (lambda value: None)
        self._lock = threading.Lock()
        self._scopes = {(): _Scope()}
        self._levels = {}

    def level_of(self, name):
        """0: lookup `name` runs once per invocation; N: once per item of fan_out level N (lookup_level)."""
        if name not in self._levels:
            definitions = {section: {key: value for key, value in self.definitions[section].items()
                                     if self.explicit[section].get(key) is None} for section in SECTIONS}
            self._levels[name] = lookup_level(name, self.lookups, definitions, self.item_names)
        return self._levels[name]

    def scope(self, chain):
        """The lookups kept for the items of `chain` (outermost first; () the invocation's)."""
        key = tuple(item.key for item in chain)
        with self._lock:
            return self._scopes.setdefault(key, _Scope())

    def release(self, chain):
        """Drops what was kept for the item that ends `chain` and its items (its passes have ended)."""
        key = tuple(item.key for item in chain)
        with self._lock:
            for found in [found for found in self._scopes if key and found[:len(key)] == key]:
                del self._scopes[found]

    # --- public ---------------------------------------------------------------------------------------------

    def items(self, chain=()):
        """
        The items of the fan_out level under `chain` (the outer items, outermost first; () the outermost level's),
        as (label, item); [(None, None)] without runtime.fan_out.
        """
        if not self.levels:
            return [(None, None)]
        chain = tuple(chain)
        level = self.levels[len(chain)]
        over, parent = level["over"], chain[-1].key if chain else ()
        pass_ = _Pass(self, chain)
        if over in self.lookups:
            rows = pass_.lookup(over)
            if not isinstance(rows, list):
                raise LookupFailedError("fan_out.over: lookup %r must have rows: many" % over)
            key = level.get("key") or (next(iter(rows[0])) if rows else None)
            items = [_Item(str(row.get(key)), row, over, level["as"], (*parent, index))
                     for index, row in enumerate(rows)]
        else:
            values = pass_.input_value("config", over)
            values = values if isinstance(values, list) else [] if values is None else [values]
            items = [_Item(str(value), value, None, level["as"], (*parent, index))
                     for index, value in enumerate(values)]
        picks = [pick for pick in self.picks if pick.level == len(chain)]
        if picks:
            items = pick_items(items, picks, over + describe_chain(chain, " for "))
        if not items and level["on_empty"] == "fail":
            raise LookupFailedError("fan_out: %s gave no item%s%s (on_empty: fail)" % (
                over, " picked by " + ", ".join(pick.describe() for pick in picks) if picks else "",
                describe_chain(chain, " for ")))
        return [(item.label, item) for item in items]

    def value(self, name):
        """The value of lookup `name` for the invocation (rows, a row or a value), fetched once."""
        return _Pass(self, ()).lookup(name)

    def input_level(self, section, name):
        """0: input `name` has one value per invocation; N: one per item of fan_out level N (what it is bound to)."""
        definition = self.definitions[section].get(name)
        binding = definition.get("lookup") if isinstance(definition, dict) else None
        if self.explicit[section].get(name) is not None or not isinstance(binding, dict) or not binding.get("from"):
            return 0
        return self.level_of(binding["from"])

    def inputs(self, chain=(), *, partial=False):
        """
        (config, secrets): the explicit values plus every lookup-bound input's value, for one pass: `chain` is its
        items, outermost first (or its one item). `partial`: for an outer item, only the inputs of its level and above.
        """
        chain = (chain,) if isinstance(chain, _Item) else tuple(chain or ())
        pass_ = _Pass(self, chain)
        found = {section: dict(self.explicit[section]) for section in SECTIONS}
        for section in SECTIONS:
            for name, definition in self.definitions[section].items():
                if found[section].get(name) is None and isinstance(definition, dict) and definition.get("lookup") \
                        and not (partial and self.input_level(section, name) > len(chain)):
                    found[section][name] = pass_.input_value(section, name)
        return found["config"], found["secrets"]

    def input_values(self, section, names, chain=()):
        """{name: value} of `section`'s inputs `names` for the items of `chain` (outermost first), typed by spec."""
        pass_, today = _Pass(self, tuple(chain)), job_today(self.job, config=self.explicit["config"])
        found = {}
        for name in names:
            value, definition = pass_.input_value(section, name), self.definitions[section].get(name)
            found[name] = value if value is None or not isinstance(definition, dict) else resolve_inputs(
                {name: definition}, {name: value}, section, today=today, hide_values=section == "secrets")[name]
        return found


class _Pass:
    """One pass's resolution (or an outer item's, for its level's items): its inputs here, lookups in their scopes."""

    def __init__(self, lookups, chain):
        self.owner, self.chain = lookups, chain
        self.values, self.active = {}, []

    def input_value(self, section, name):
        key = (section, name)
        if key not in self.values:
            self.values[key] = self._input_value(section, name)
        return self.values[key]

    def _input_value(self, section, name):
        owner = self.owner
        explicit = owner.explicit[section].get(name)
        definition = owner.definitions[section].get(name)
        if not isinstance(definition, dict):
            return explicit
        binding = definition.get("lookup")
        if explicit is not None or not binding:
            raw = explicit if explicit is not None else definition.get("default")
            # typed, so a list input renders as a list; a secret's problem never shows its value
            return None if raw is None else resolve_inputs({name: definition}, {name: raw}, section,
                                                           today=job_today(owner.job,
                                                                           config=owner.explicit["config"]),
                                                           hide_values=section == "secrets")[name]
        what = "%s %r (lookup %s%s)" % (section, name, binding.get("from"),
                                         "." + binding["field"] if binding.get("field") else "")
        try:
            value = extract(self.lookup(binding["from"]), binding.get("field"))
            if not (definition.get("type") == "list" and isinstance(value, list)):
                value = text_value(value, what)
        except LookupValueError as exc:
            raise LookupFailedError("%s: %s" % (what, exc)) from None
        if section == "secrets":
            owner._enrol(value)
        return value

    def lookup(self, name):
        owner = self.owner
        if name in owner.item_names:
            return self._item_row(name)
        if name not in owner.lookups:
            raise LookupFailedError("lookup %r is not declared in spec.lookups" % name)
        level = owner.level_of(name)
        if level > len(self.chain):
            item = owner.item_names[level - 1]
            raise LookupFailedError("lookup %r reads the fan_out item %r: it runs once per %s, after its level's "
                                    "items are listed" % (name, item, item))
        scope = owner.scope(self.chain[:level])
        if name in scope.values:
            return scope.values[name]
        if name in self.active:
            raise LookupFailedError("lookups depend on each other: %s" % " -> ".join([*self.active, name]))
        self.active.append(name)
        try:
            with scope.lock:                       # the item's other passes wait for its value (or its failure)
                return self._fetch(name, scope)
        finally:
            self.active.pop()

    def _fetch(self, name, scope):
        if name in scope.errors:
            raise scope.errors[name]
        if name not in scope.values:
            spec, started = self.owner.lookups[name], time.monotonic()
            chain = self.chain[:self.owner.level_of(name)]
            # logged as the items it runs for (none: once per run), not as the pass that needed it first
            with log_context(lookup=name, item=item_context(chain)):
                try:
                    scope.values[name] = fetch(name, spec, _Context(self))
                except Exception as exc:
                    if not getattr(exc, "streamwright_logged", False):     # once, by the lookup that failed first
                        LOG.error("lookup %s failed after %.1f s%s: %s", name, time.monotonic() - started,
                                  describe_chain(chain, " for "), exc,
                                  extra=fields(event="lookup_failed", lookup=name, kind=spec.get("type"),
                                               duration_ms=round((time.monotonic() - started) * 1000)))
                        exc.streamwright_logged = True
                    scope.errors[name] = exc
                    raise
        return scope.values[name]

    def _item_row(self, name):
        index = self.owner.item_names.index(name)
        if index >= len(self.chain):
            raise LookupFailedError("%r is a fan_out item: only what runs once per %s can read it" % (name, name))
        item = self.chain[index]
        if item.source is None:
            return item.value
        scope = self.owner.scope(self.chain[:index + 1])
        with scope.lock:                           # its transforms run once, for all its passes
            if _ROW not in scope.values:
                scope.values[_ROW] = transform_row(item.source, self.owner.lookups[item.source], item.value,
                                                   _Context(self))
            return scope.values[_ROW]

    def reference(self, namespace, path, row=None):
        if namespace == "row" and row is not None:
            return extract(row, path)
        if namespace in SECTIONS:
            head, _, rest = path.partition(".")
            value = self.input_value(namespace, head)
            return extract(value, rest) if rest else value
        if namespace in self.owner.item_names:
            return extract(self._item_row(namespace), path)
        raise LookupFailedError("{{ %s.%s }} is not %s" % (namespace, path, ", ".join(
            ["config", "secrets", "row", *self.owner.item_names])))


class _Context:
    """
    What a provider needs: render(node), job, allow_exec, base_dir, enrol(value), with_row(row), lookup(name), redact,
    row_values, timezone (the job's) and concurrency (fan_out's, for a listing per row).
    """

    def __init__(self, pass_, row=None):
        self.pass_, self.row = pass_, row
        owner = pass_.owner
        self.job, self.allow_exec, self.base_dir, self.enrol = owner.job, owner.allow_exec, owner.base_dir, \
            owner._enrol
        self.redact, self.row_values = owner.redact, owner.row_values
        self.timezone = job_timezone(owner.job, owner.explicit["config"])
        self.concurrency = int((owner.fan_out or {}).get("concurrency") or 1)

    def with_row(self, row):
        return _Context(self.pass_, row)

    def lookup(self, name):
        """Another lookup's value (or the fan-out item's row)."""
        return self.pass_.lookup(name)

    def render(self, node):
        if isinstance(node, str):
            whole = MOUSTACHE.fullmatch(node.strip())
            if whole and REFERENCE.match(whole.group(1)):
                return self._value(whole.group(1))
            return MOUSTACHE.sub(self._text, node)
        if isinstance(node, list):
            return [self.render(item) for item in node]
        if isinstance(node, dict):
            return {key: self.render(value) for key, value in node.items()}
        return node

    def _value(self, expr):
        namespace, path = REFERENCE.match(expr).groups()
        try:
            return self.pass_.reference(namespace, path, self.row)
        except LookupValueError as exc:
            raise LookupFailedError("{{ %s }}: %s" % (expr.strip(), exc)) from None

    def _text(self, match):
        hit = REFERENCE.match(match.group(1))
        if not hit:
            return match.group(0)
        value = self._value(match.group(1))
        return "" if value is None else ",".join(map(str, value)) if isinstance(value, list) else str(value)


def describe_chain(chain, prefix=""):
    """`prefix` and the items of `chain` as a person reads them (`account 502 feed f1`), or "" for none."""
    return prefix + " ".join("%s %s" % (item.name, item.label) for item in chain) if chain else ""


def item_context(chain):
    """The log context's `item` for the items of `chain` (`account=502 feed=f1`); None for none (the run's)."""
    return " ".join("%s=%s" % (item.name, item.label) for item in chain) or None

