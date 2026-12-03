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
Table sw_run_logs: where each run of a job wrote its log file (--log-dir, STREAMWRIGHT_LOG_DIR), written when the run
opens its state store and again when it ends: a run that dies leaves its row `writing`.
"""

from sqlalchemy import BigInteger, Column, Index, Integer, PrimaryKeyConstraint, String, Table

from streamwright.core.jobs.state.tables.base import (
    JSON_TYPE,
    KEY_LEN,
    PATH_LEN,
    STATUS_LEN,
    TIMESTAMP_TYPE,
    created_at_column,
    metadata,
)

__all__ = ["sw_run_logs"]

sw_run_logs = Table(
    "sw_run_logs",
    metadata,
    Column("job_name", String(KEY_LEN), nullable=False, comment="The job that ran."),
    Column("run_id", String(KEY_LEN), nullable=False, comment="The run (sw_runs.run_id, the request id of its lines)."),
    Column("host", String(KEY_LEN), nullable=True, comment="The host that wrote the file."),
    Column("path", String(PATH_LEN), nullable=False,
           comment="The file, as the host that wrote it names it: <log dir>/YYYY/MM/DD/<job>.<run_id>.<time>.log, "
                   ".log.gz once the run ended."),
    Column("status", String(STATUS_LEN), nullable=False,
           comment="writing (running, or the run died), complete, cut (over --log-max-size: its middle dropped) or "
                   "failed (the file could not be written)."),
    Column("bytes", BigInteger, nullable=True, comment="The bytes of log lines the run wrote (before compression)."),
    Column("stored_bytes", BigInteger, nullable=True, comment="The file's size once the run ended."),
    Column("line_count", BigInteger, nullable=True, comment="The lines in the file (with the drop line when cut)."),
    Column("error_count", Integer, nullable=True, comment="The run's ERROR and CRITICAL lines."),
    Column("warning_count", Integer, nullable=True, comment="The run's WARNING lines."),
    Column("blocks", JSON_TYPE, nullable=True,
           comment="The .log.gz file's blocks, [[byte offset, first line], ...]: each block can be read alone."),
    Column("started_at", TIMESTAMP_TYPE, nullable=False, comment="When the run started."),
    Column("finished_at", TIMESTAMP_TYPE, nullable=True, comment="When the run ended (NULL while writing)."),
    created_at_column(),
    PrimaryKeyConstraint("job_name", "run_id", name="pk_sw_run_logs"),
    Index("ix_sw_run_logs__job_name_started_at", "job_name", "started_at"),
    comment="Each run's log file (--log-dir): the host that wrote it, its path, and its size and counts once the run "
            "ended.",
)
