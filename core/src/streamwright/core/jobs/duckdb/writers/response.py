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
Response outputs (`provider: response`): an output's rows come back to the caller in the run's result instead of
being written. A response holds at most the output's `max_rows` rows; past them the rows are counted, not kept
(`truncated`). Nothing of a response is stored: its receipt has the count only, and a resumed batch recomputes it.

    {"rows": [{...}, ...], "total": 1250, "complete": false, "truncated": true}

`complete` is false when rows are missing: truncated, or (`reason`) the rows the response reads were not there.
"""

import json
import math

from streamwright.core.jobs.write_rules import WriteTarget

__all__ = ["DEFAULT_MAX_ROWS", "RESPONSE_DESTINATION", "RESPONSE_TARGET", "add_response", "capped",
           "incomplete_response", "json_rows", "merge_responses", "read_response", "redact_response"]

DEFAULT_MAX_ROWS = 1000
RESPONSE_DESTINATION = "the response"
RESPONSE_TARGET = WriteTarget(name="response", modes=(), keys=("max_rows",))


def json_rows(names, rows):
    """Rows as JSON-ready dicts: dates, decimals and other non-JSON values as text; NaN and infinities as null."""
    return [_finite(json.loads(json.dumps(dict(zip(names, row, strict=True)), default=str))) for row in rows]


def _finite(value):
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, list):
        return [_finite(item) for item in value]
    if isinstance(value, dict):
        return {key: _finite(item) for key, item in value.items()}
    return value


def read_response(con, relation, max_rows):
    """(rows, total) of `relation`: its first max_rows rows, in its order; the total counted only past them."""
    cursor = con.execute("SELECT * FROM %s LIMIT %d" % (relation, max_rows + 1))
    names = [column[0] for column in cursor.description]
    rows = cursor.fetchall()
    total = len(rows) if len(rows) <= max_rows else con.execute("SELECT count(*) FROM %s" % relation).fetchone()[0]
    return json_rows(names, rows[:max_rows]), total


def add_response(responses, name, rows, total, max_rows):
    """Adds a batch's rows to the run's response `name` (a run of several batches returns them all, up to max_rows)."""
    entry = responses.setdefault(name, {"rows": [], "total": 0, "complete": True, "truncated": False})
    entry["rows"].extend(rows[:max(0, max_rows - len(entry["rows"]))])
    entry["total"] += total
    entry["truncated"] = entry["total"] > len(entry["rows"])
    entry["complete"] = entry["complete"] and not entry["truncated"]
    return entry


def incomplete_response(responses, name, reason):
    """Marks the response `name` incomplete for `reason` (its rows could not all be produced)."""
    entry = responses.setdefault(name, {"rows": [], "total": 0, "complete": True, "truncated": False})
    entry.update(complete=False, reason=reason)
    return entry


def merge_responses(into, responses, limits=None):
    """
    Adds one batch's or pass's responses to `into`, their rows after the earlier ones: at most `limits[name]` rows
    per response when given (a run's batches), else all (runtime.fan_out's passes).
    """
    for name, entry in responses.items():
        total = into.setdefault(name, {"rows": [], "total": 0, "complete": True, "truncated": False})
        limit = (limits or {}).get(name)
        total["rows"].extend(entry["rows"] if limit is None else entry["rows"][:max(0, limit - len(total["rows"]))])
        total["total"] += entry["total"]
        total["truncated"] = total["truncated"] or entry["truncated"] or (
            limit is not None and total["total"] > len(total["rows"]))
        total["complete"] = total["complete"] and entry["complete"] and not total["truncated"]
        if entry.get("reason") and not total.get("reason"):
            total["reason"] = entry["reason"]
    return into


def capped(entry, limit):
    """A response with at most `limit` rows (truncated beyond)."""
    if len(entry["rows"]) <= limit:
        return entry
    return dict(entry, rows=entry["rows"][:limit], truncated=True, complete=False)


def redact_response(entry, redact):
    """A copy of a response with every text value passed through `redact` (secret values masked)."""
    def clean(value):
        if isinstance(value, str):
            return redact(value)
        if isinstance(value, list):
            return [clean(item) for item in value]
        if isinstance(value, dict):
            return {key: clean(item) for key, item in value.items()}
        return value
    return dict(entry, rows=clean(entry["rows"]))
