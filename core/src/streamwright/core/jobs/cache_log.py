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
The log lines of a call step's cache (streamwright.cache), each with its event:

    cache_hit         a fresh answer is read: no call
    cache_miss        no fresh answer: this run calls
    cache_stored      the call's records are stored
    cache_stale       an expired answer is read while another run refreshes it (within `stale`)
    cache_fallback    the call failed before its first record: an expired answer stands in (WARNING)
    cache_wait        another run's refresh is awaited (once a minute)
    cache_superseded  another run stored its answer first: its answer is kept

Each names its answer by its label (the rendered `key`, else the call) and `cache_key`, the first 12 characters of
its key (the KEY column of `state cache list`), with `cache_scope` (session or store), `records` and `age_s`.
"""

import datetime
import logging
from dataclasses import dataclass

from streamwright.core.runtime.logs.lines import fields, utc_now

__all__ = ["KEY_CHARS", "CacheLog", "age_since", "age_text"]

LOG = logging.getLogger("streamwright.cache")
KEY_CHARS = 12


def age_since(stored_at):
    """Seconds since an ISO 8601 UTC time (a store answer's fetched_at), or None."""
    try:
        stored = datetime.datetime.fromisoformat(str(stored_at).replace("Z", "+00:00"))
    except ValueError:
        return None
    return max(0.0, (utc_now() - stored).total_seconds()) if stored.tzinfo else None


def age_text(seconds):
    """`12 s`, `4 min`, `2.5 h`."""
    if seconds < 60:
        return "%d s" % seconds
    if seconds < 3600:
        return "%d min" % (seconds // 60)
    return "%.1f h" % (seconds / 3600)


@dataclass(frozen=True)
class CacheLog:
    """The cache lines of one call of a cached step: its step, answer label, key and scope (session or store)."""
    step: str
    label: str
    key: str
    scope: str

    def _say(self, level, event, text, *, records=None, age=None):
        where = ", ".join(filter(None, [self.label, "key %s" % self.key[:KEY_CHARS]]))
        LOG.log(level, "step %s: %s", self.step, text.replace("{where}", where),
                extra=fields(event=event, cache_key=self.key[:KEY_CHARS], cache_scope=self.scope, records=records,
                             age_s=None if age is None else round(age)))

    @staticmethod
    def _records(answer, kind="cached"):
        old = "" if answer.age is None else ", %s old," % age_text(answer.age)
        return "%d %s record(s)%s" % (answer.count, kind, old)

    def hit(self, answer):
        self._say(logging.INFO, "cache_hit", "%s ({where})" % self._records(answer).rstrip(","),
                  records=answer.count, age=answer.age)

    def miss(self):
        self._say(logging.INFO, "cache_miss", "not cached or expired ({where}): calling")

    def stored(self, parts):
        self._say(logging.INFO, "cache_stored", "%d record(s) cached in %d part(s) ({where})" % (
            parts.records, parts.parts), records=parts.records)

    def stale(self, answer):
        self._say(logging.INFO, "cache_stale", "%s while another run refreshes them ({where})" % self._records(
            answer, "stale cached"), records=answer.count, age=answer.age)

    def fallback(self, error, answer):
        self._say(logging.WARNING, "cache_fallback", "the call failed (%s): %s stand in ({where})" % (
            type(error).__name__, self._records(answer, "stale cached")), records=answer.count, age=answer.age)

    def wait(self, seconds):
        self._say(logging.INFO, "cache_wait", "waiting %ds for another run's refresh ({where})" % seconds)

    def superseded(self):
        self._say(logging.INFO, "cache_superseded", "another run refreshed it first: its answer is kept ({where})")
