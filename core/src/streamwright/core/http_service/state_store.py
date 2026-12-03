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
A service's state database opened from its StateSpec: by the URL's dialect, or by its connector's own state support, as
a job's runtime.state.connection is.
"""

from streamwright.core.jobs.duckdb.state_connections import open_connection_state
from streamwright.core.jobs.state.url import open_url

__all__ = ["open_state"]


def open_state(spec, *, existing=False, read_only=False):
    """
    The state store of a StateSpec; raises ValueError when it cannot be opened (the reason). `existing`: a SQLite or
    DuckDB file must be there already (a reader never leaves an empty database behind).
    """
    if spec.url is not None:
        return open_url(spec.url, existing=existing, read_only=read_only)
    return open_connection_state("state", dict(spec.connection), spec.schema, where="state.connection")
