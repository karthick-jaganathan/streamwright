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
The parts of a source that work as a job's: its inputs with their `lookup:` bindings, spec.lookups, `connections`
(databases) and runtime.state, shaped as a job manifest holds them - what the jobs' lookups and state store read.
"""

__all__ = ["has_store", "job_view"]


def _mapping(value):
    return value if isinstance(value, dict) else {}


def job_view(source):
    """A job-shaped view of `source` (its own values, not copies): name, spec, connections, runtime state and zone."""
    spec, runtime = _mapping(source.get("spec")), _mapping(source.get("runtime"))
    view_runtime = {"state": runtime["state"]} if isinstance(runtime.get("state"), dict) else {}
    if source.get("timezone") is not None:
        view_runtime["timezone"] = source["timezone"]
    return {"name": source.get("name"),
            "spec": {key: spec[key] for key in ("config", "secrets", "lookups") if isinstance(spec.get(key), dict)},
            "connections": _mapping(source.get("connections")),
            "runtime": view_runtime}


def has_store(source):
    """Whether the source keeps its bookmarks in a state store (runtime.state names one)."""
    state = _mapping(_mapping(source.get("runtime")).get("state"))
    return bool(state.get("sqlite") or state.get("connection"))
