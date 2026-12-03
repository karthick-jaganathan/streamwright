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

"""`streamwright state cache list | clear`: the answers call steps keep in the state store (cache: {scope: store})."""

import json
import sys

from streamwright.core.cli.state_batches import FAILURE, INVALID_INPUT, SUCCESS, change_store, read_store, state_store
from streamwright.core.jobs.cache_log import KEY_CHARS

__all__ = ["cmd_cache_clear", "cmd_cache_list"]


def cmd_cache_list(args) -> int:
    """
    The cached answers (of one job): job, step, key (its first 12 characters, as the cache's log lines name it), state,
    records, parts, size, expiry and label.
    """
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    entries = read_store(store, lambda: store.cache_list(args.job))
    if entries is None:
        return FAILURE
    if args.json:
        for entry in entries:
            sys.stdout.write(json.dumps(entry, default=str, sort_keys=True) + "\n")
        return SUCCESS
    for entry in entries:
        state = "refreshing" if entry["refreshing"] else "fresh" if entry["fresh"] else "expired"
        sys.stdout.write("%-24s %-24s %-12s %-10s %8d record(s) %4d part(s) %10d bytes  until %s  %s\n" % (
            entry["job_name"], entry["step"], entry["cache_key"][:KEY_CHARS], state, entry["record_count"],
            entry["part_count"], entry["stored_bytes"], entry["expires_at"] or "-", entry["label"] or ""))
    if not entries:
        sys.stdout.write("no cached answer%s\n" % (" of %s" % args.job if args.job else ""))
    return SUCCESS


def cmd_cache_clear(args) -> int:
    """Deletes a job's cached answers (of one step): the next call fetches again."""
    store = state_store(args)
    if store is None:
        return INVALID_INPUT
    done, cleared = change_store(store, "cache clear", lambda: store.cache_clear(args.job, args.step))
    if not done:
        return FAILURE
    sys.stdout.write("cleared %d cached answer(s) of %s%s\n" % (cleared, args.job,
                                                                 " step %s" % args.step if args.step else ""))
    return SUCCESS
