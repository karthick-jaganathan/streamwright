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
Error rules: what a rejected apply row means. A job's `apply.error_rules` and a connector's `error_rules` (its
defaults, after the job's) tag each rejected row and say what it does; the first rule that matches wins:

    - tag: click_too_old                      # free text: your name for this error
      match: {code: [EXPIRED_EVENT, TOO_RECENT_EVENT]}
      then: ignore                            # ignore | continue | fail

`match` (every key must match): `code` (the row's error code: one value or a list), `message_pattern` (a regex,
re.search on its error message, or a list of them: any) and the connector's `error_fields` (the vendor error's
details, e.g. Meta's `subcode`: one value or a list). Values compare as text, so 2804003 matches "2804003".

`then`: `ignore` (a known, expected rejection: recorded and tagged, never fails the batch and never counts toward
`error_threshold`), `continue` (recorded and tagged, counted by `error_threshold`), `fail` (fails the batch at once). A
row no rule matches is tagged `unclassified` and does what `on_row_error` says (continue or fail).
"""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

__all__ = ["CODE", "MESSAGE_PATTERN", "THEN", "UNCLASSIFIED", "ErrorRule", "classify", "parse_rules", "rule_problems"]

THEN = ("ignore", "continue", "fail")
CODE = "code"
MESSAGE_PATTERN = "message_pattern"
UNCLASSIFIED = "unclassified"                 # the tag of a rejected row no rule matches
_RULE_KEYS = ("tag", "match", "then")
_TAG = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$")


def _texts(value):
    """The values a match key takes, as text: one value or a list of them (None: not a match value)."""
    items = value if isinstance(value, list) else [value]
    if not items or any(isinstance(item, bool) or not isinstance(item, (str, int, float)) for item in items):
        return None
    return tuple(str(item) for item in items)


@dataclass(frozen=True)
class ErrorRule:
    """One rule, checked (see `rule_problems`) and compiled."""
    tag: str
    then: str
    codes: tuple[str, ...] = ()
    patterns: tuple[re.Pattern, ...] = ()        # message_pattern: one matching is enough
    fields: Mapping[str, tuple[str, ...]] = field(default_factory=dict)

    def matches(self, code: Any, message: str | None, details: Mapping[str, Any] | None) -> bool:
        if self.codes and (code is None or str(code) not in self.codes):
            return False
        if self.patterns and not any(pattern.search(message or "") for pattern in self.patterns):
            return False
        details = details or {}
        return all(name in details and details[name] is not None and str(details[name]) in values
                   for name, values in self.fields.items())


def _pattern_problems(value: Any, where: str) -> list[str]:
    """What is wrong with a message_pattern: a regular expression, or a list of them."""
    patterns = value if isinstance(value, list) else [value]
    if not patterns or not all(isinstance(pattern, str) and pattern for pattern in patterns):
        return ["%s is a regular expression or a list of them" % where]
    found = []
    for pattern in patterns:
        try:
            re.compile(pattern)
        except re.error as exc:
            found.append("%s: %r is not a regular expression (%s)" % (where, pattern, exc))
    return found


def rule_problems(rule: Any, error_fields: Sequence[str], where: str = "") -> list[str]:
    """What is wrong with one rule (as written), given the connector's `error_fields`; [] when it is good."""
    at = where and where + ": "
    if not isinstance(rule, Mapping):
        return ["%sa rule is a mapping {tag, match, then}" % at]
    found = ["%s%s is not a key of a rule (tag, match, then)" % (at, key) for key in rule if key not in _RULE_KEYS]
    tag = rule.get("tag")
    if not isinstance(tag, str) or not _TAG.match(tag):
        found.append("%stag is a name: letters, digits, _ . : - (up to 64)" % at)
    elif tag == UNCLASSIFIED:
        found.append("%stag %s is the tag of a row no rule matches" % (at, UNCLASSIFIED))
    if rule.get("then") not in THEN:
        found.append("%sthen is one of: %s" % (at, ", ".join(THEN)))
    match = rule.get("match")
    if not isinstance(match, Mapping) or not match:
        return [*found, "%smatch is a mapping of at least one key (%s or a field of the error)" % (
            at, ", ".join((CODE, MESSAGE_PATTERN)))]
    known = (CODE, MESSAGE_PATTERN, *error_fields)
    for key, value in match.items():
        if key not in known:
            fields = ", ".join(error_fields) if error_fields else "none: it records only a code and a message"
            found.append("%smatch.%s: not a field of the error (code, message_pattern; the connector's fields: %s)"
                         % (at, key, fields))
        elif key == MESSAGE_PATTERN:
            found.extend(_pattern_problems(value, "%smatch.%s" % (at, key)))
        elif _texts(value) is None:
            found.append("%smatch.%s is a value (text or a number) or a list of them" % (at, key))
    return found


def parse_rules(rules: Sequence[Mapping[str, Any]] | None) -> tuple[ErrorRule, ...]:
    """Compiled rules (checked by `rule_problems` beforehand)."""
    found = []
    for rule in rules or ():
        match = dict(rule["match"])
        pattern = match.pop(MESSAGE_PATTERN, None)
        codes = match.pop(CODE, None)
        patterns = pattern if isinstance(pattern, list) else [pattern] if pattern else []
        found.append(ErrorRule(rule["tag"], rule["then"], _texts(codes) if codes is not None else (),
                               tuple(re.compile(item) for item in patterns),
                               {name: _texts(value) for name, value in match.items()}))
    return tuple(found)


def classify(rules: Sequence[ErrorRule], fallback: str, code: Any, message: str | None,
             details: Mapping[str, Any] | None) -> tuple[str, str]:
    """(tag, then) of a rejected row: the first rule that matches, else (unclassified, `fallback`: on_row_error)."""
    rule = next((rule for rule in rules if rule.matches(code, message, details)), None)
    return (rule.tag, rule.then) if rule else (UNCLASSIFIED, fallback)
