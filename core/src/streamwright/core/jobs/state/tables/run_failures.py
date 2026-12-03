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
"""Table sw_run_failures: what failed in a run of a job (its fan_out passes and items), also before a batch."""

from sqlalchemy import Column, Integer, PrimaryKeyConstraint, String, Table, Text

from streamwright.core.jobs.state.tables.base import KEY_LEN, STATUS_LEN, created_at_column, metadata

__all__ = ["sw_run_failures"]

sw_run_failures = Table(
    "sw_run_failures",
    metadata,
    Column("job_name", String(KEY_LEN), nullable=False, comment="The job that ran."),
    Column("run_id", String(KEY_LEN), nullable=False, comment="The run (sw_runs.run_id)."),
    Column("ordinal", Integer, nullable=False, comment="The failure's place in the run, from 0."),
    Column("item", Text, nullable=False,
           comment="What failed: its fan_out items, outermost first (account=502 feed=f1)."),
    Column("job_ids", Text, nullable=True,
           comment="Its batches, comma-separated (NULL: it failed before it had a batch)."),
    Column("error_message", Text, nullable=True, comment="Its error, redacted."),
    Column("status", String(STATUS_LEN), nullable=False, server_default="failed",
           comment="failed, or busy (another run held its lease)."),
    created_at_column(),
    PrimaryKeyConstraint("job_name", "run_id", "ordinal", name="pk_sw_run_failures"),
    comment="What did not complete in a run, with its error: its fan_out passes that failed or found their lease "
            "held, and the items whose own items could not be listed (at most 200 a run).",
)
