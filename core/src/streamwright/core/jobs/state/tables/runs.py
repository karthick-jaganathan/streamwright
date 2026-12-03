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

"""Table sw_runs: each run of a job, written when it ends: its outcome, and an error no batch holds."""

from sqlalchemy import BigInteger, Column, Index, Integer, PrimaryKeyConstraint, String, Table, Text

from streamwright.core.jobs.state.tables.base import KEY_LEN, STATUS_LEN, TIMESTAMP_TYPE, created_at_column, metadata

__all__ = ["sw_runs"]

sw_runs = Table(
    "sw_runs",
    metadata,
    Column("job_name", String(KEY_LEN), nullable=False, comment="The job that ran."),
    Column("run_id", String(KEY_LEN), nullable=False, comment="The run's request id (as in its log lines)."),
    Column("status", String(STATUS_LEN), nullable=False, comment="succeeded, failed or skipped."),
    Column("started_at", TIMESTAMP_TYPE, nullable=False, comment="When the run started."),
    Column("finished_at", TIMESTAMP_TYPE, nullable=False, comment="When the run ended."),
    Column("duration_ms", BigInteger, nullable=False, comment="Milliseconds from start to end."),
    Column("batches", Integer, nullable=False, server_default="0", comment="Batches the run worked on."),
    Column("passes", Integer, nullable=True, comment="Fan-out passes (NULL without fan-out)."),
    Column("failed_passes", Integer, nullable=True, comment="Fan-out passes that failed or did not run."),
    Column("unbatched_failures", Integer, nullable=False, server_default="0",
           comment="Failures no batch holds: the run, or a pass, failed before it had a batch (a lookup, a "
                   "database that cannot be reached)."),
    Column("error_message", Text, nullable=True, comment="The run's error, redacted (NULL when it succeeded)."),
    Column("owner_id", String(KEY_LEN), nullable=True, comment="Who ran it (host:pid)."),
    created_at_column(),
    PrimaryKeyConstraint("job_name", "run_id", name="pk_sw_runs"),
    Index("ix_sw_runs__job_name_started_at", "job_name", "started_at"),
    comment="Each run of a job: its outcome when it ended, with the failures that left no batch.",
)
