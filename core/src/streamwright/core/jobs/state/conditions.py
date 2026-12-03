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

"""
Conditions on the text columns of the state tables (the console's filters): (field, op, value) triples, all of which a
row must meet, case aside; a missing value is empty text. OPS: contains, not_contains, equals, not_equals, starts_with.
Each list names the fields it takes (RUN_FIELDS: sw_runs; REQUEST_FIELDS: sw_requests; LEASE_FIELDS: sw_leases, where
a job-wide lease's token is empty); `meets` checks the same
conditions on values already read.
"""

from types import MappingProxyType

__all__ = ["LEASE_FIELDS", "OPS", "REQUEST_FIELDS", "RUN_FIELDS", "condition_sql", "meets"]

OPS = ("contains", "not_contains", "equals", "not_equals", "starts_with")
RUN_FIELDS = MappingProxyType({"job": "job_name", "run": "run_id", "error": "error_message"})
REQUEST_FIELDS = MappingProxyType({"job": "job_name", "run": "run_id", "caller": "principal", "error": "error_code"})
LEASE_FIELDS = MappingProxyType({"job": "job_name", "token": "token", "holder": "worker_id"})
_SQL = MappingProxyType({"contains": ("LIKE", "%{}%"), "not_contains": ("NOT LIKE", "%{}%"), "equals": ("=", "{}"),
                         "not_equals": ("<>", "{}"), "starts_with": ("LIKE", "{}%")})


def _like(text):
    return "".join("!" + c if c in "!%_" else c for c in text)          # ! escapes LIKE's wildcards


def condition_sql(conditions, fields):
    """([SQL, ...], [arg, ...]) of `conditions` over the columns `fields` names (ValueError for another field or op)."""
    where, args = [], []
    for field, op, value in conditions or ():
        if field not in fields or op not in _SQL:
            raise ValueError("condition %s %s: fields %s; ops %s" % (field, op, ", ".join(fields), ", ".join(OPS)))
        operator, pattern = _SQL[op]
        text = str(value).lower()
        like = "LIKE" in operator
        where.append("LOWER(COALESCE(%s, '')) %s ?%s" % (fields[field], operator, " ESCAPE '!'" if like else ""))
        args.append(pattern.format(_like(text) if like else text))
    return where, args


def meets(conditions, values):
    """Whether `values` ({field: text or None}) meet every condition on their fields (the others are not theirs)."""
    for field, op, value in conditions or ():
        if field not in values:
            continue
        found, wanted = str(values.get(field) or "").lower(), str(value).lower()
        if not {"contains": wanted in found, "not_contains": wanted not in found, "equals": found == wanted,
                "not_equals": found != wanted, "starts_with": found.startswith(wanted)}[op]:
            return False
    return True
