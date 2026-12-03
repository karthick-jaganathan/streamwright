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

"""Table sw_job_acks: the problems an operator acknowledged (`streamwright state ack`): a batch's or a failed run's."""

from sqlalchemy import Column, PrimaryKeyConstraint, String, Table, Text

from streamwright.core.jobs.state.tables.base import KEY_LEN, STATUS_LEN, TIMESTAMP_TYPE, metadata

__all__ = ["sw_job_acks"]

sw_job_acks = Table(
    "sw_job_acks",
    metadata,
    Column("job_name", String(KEY_LEN), nullable=False, comment="Pipeline (job manifest) name."),
    Column("target", String(KEY_LEN), nullable=False,
           comment="What was acknowledged: a batch's job id (sw_jobs.job_id) or a run's id (sw_runs.run_id)."),
    Column("kind", String(STATUS_LEN), nullable=False,
           comment="The problem acknowledged: failed, held, interrupted or rejected (a batch's), or run (a failed "
                   "run's). The acknowledgement holds while the problem is the same."),
    Column("scope", String(KEY_LEN), nullable=False, server_default="",
           comment="The batch's scope (runtime.state.scope); empty for a run or a job without scopes."),
    Column("note", Text, nullable=True, comment="Why (state ack --note)."),
    Column("acked_by", String(KEY_LEN), nullable=False, comment="Who: user@host of the state CLI."),
    Column("acked_at", TIMESTAMP_TYPE, nullable=False, comment="When (the database's clock)."),
    PrimaryKeyConstraint("job_name", "target", name="pk_sw_job_acks"),
    comment="Acknowledged problems: the console lists them under Acknowledged instead of Needs attention. A batch or "
            "run keeps its status; a retry, resend or skip of the batch drops its acknowledgement, and purging the "
            "batch or run deletes it.",
)
