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

"""Table sw_job_keys: the idempotency keys of a job's work (runtime.state.job_key), kept apart from its batches."""

from sqlalchemy import Column, Index, PrimaryKeyConstraint, String, Table

from streamwright.core.jobs.state.tables.base import (
    KEY_LEN,
    STATUS_LEN,
    TIMESTAMP_TYPE,
    created_at_column,
    metadata,
    updated_at_column,
)

__all__ = ["sw_job_keys"]

sw_job_keys = Table(
    "sw_job_keys",
    metadata,
    Column("job_name", String(KEY_LEN), nullable=False, comment="Pipeline (job manifest) name."),
    Column("key_scope", String(KEY_LEN), nullable=False, server_default="",
           comment="Where the key is unique: the batch's scope, or empty for the whole job (job_key_unique: job)."),
    Column("job_key", String(KEY_LEN), nullable=False, comment="The key (runtime.state.job_key, --job-key)."),
    Column("job_id", String(KEY_LEN), nullable=False, comment="The batch that claimed it (sw_jobs.job_id)."),
    Column("status", String(STATUS_LEN), nullable=False,
           comment="held: its batch is not finished; done: completed, or given up after it sent something."),
    Column("keep_until", TIMESTAMP_TYPE, nullable=True,
           comment="When purge may delete it (runtime.state.keep_job_keys after it was done); NULL: kept."),
    created_at_column(),
    updated_at_column(),
    PrimaryKeyConstraint("job_name", "key_scope", "job_key", name="pk_sw_job_keys"),
    Index("ix_sw_job_keys__name_job_id", "job_name", "job_id"),
    comment="Job keys: a key claimed once per scope (or job), kept after its batch is purged.",
)
