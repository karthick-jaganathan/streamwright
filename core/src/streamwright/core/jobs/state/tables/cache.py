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

"""Tables sw_cache and sw_cache_parts: call steps' cached answers (`cache: {scope: store}`), in compressed parts."""

from sqlalchemy import BigInteger, Column, Index, Integer, LargeBinary, PrimaryKeyConstraint, String, Table
from sqlalchemy.dialects.mysql import MEDIUMBLOB

from streamwright.core.jobs.state.tables.base import (
    KEY_LEN,
    TIMESTAMP_TYPE,
    created_at_column,
    metadata,
    updated_at_column,
)

__all__ = ["PART_TYPE", "sw_cache", "sw_cache_parts"]

# BYTEA, BLOB; MEDIUMBLOB on MySQL, whose BLOB holds only 64 KB (a part is at most about 1 MB compressed)
PART_TYPE = LargeBinary().with_variant(MEDIUMBLOB(), "mysql")

sw_cache = Table(
    "sw_cache",
    metadata,
    Column("job_name", String(KEY_LEN), nullable=False, comment="The job whose call step cached the answer."),
    Column("cache_key", String(64), nullable=False,
           comment="sha256 of [job, step, connection fingerprint, key or call, partition values]."),
    Column("step", String(KEY_LEN), nullable=False, comment="The call step."),
    Column("label", String(KEY_LEN), nullable=True, comment="The step's `key` (rendered) or its call, for people."),
    Column("generation", BigInteger, nullable=True, comment="The claim epoch whose parts are current; NULL until "
                                                            "filled."),
    Column("record_count", BigInteger, nullable=False, server_default="0", comment="Records in the answer."),
    Column("part_count", Integer, nullable=False, server_default="0", comment="Parts of the answer."),
    Column("stored_bytes", BigInteger, nullable=False, server_default="0", comment="Compressed bytes of its parts."),
    Column("fetched_at", TIMESTAMP_TYPE, nullable=True, comment="When the answer was stored."),
    Column("expires_at", TIMESTAMP_TYPE, nullable=True, comment="fetched_at + ttl, on the database clock."),
    Column("refresh_owner", String(KEY_LEN), nullable=True, comment="The run refreshing the answer, if one is."),
    Column("refresh_until", TIMESTAMP_TYPE, nullable=True,
           comment="Until when its claim holds (renewed with each part)."),
    Column("epoch", BigInteger, nullable=False, server_default="0", comment="Fencing: one more with each claim."),
    created_at_column(),
    updated_at_column(),
    PrimaryKeyConstraint("job_name", "cache_key", name="pk_sw_cache"),
    Index("ix_sw_cache__expires_at", "expires_at"),
    comment="Call steps' cached answers (cache: {scope: store}): one row per job and key.",
)

sw_cache_parts = Table(
    "sw_cache_parts",
    metadata,
    Column("job_name", String(KEY_LEN), nullable=False, comment="The job of the answer."),
    Column("cache_key", String(64), nullable=False, comment="The answer's key."),
    Column("generation", BigInteger, nullable=False, comment="The claim epoch that stored the part."),
    Column("part", Integer, nullable=False, comment="The part's number, from 0."),
    Column("records", PART_TYPE, nullable=False, comment="zlib-compressed JSON lines, one record each."),
    Column("record_count", Integer, nullable=False, comment="Records in the part."),
    created_at_column(),
    PrimaryKeyConstraint("job_name", "cache_key", "generation", "part", name="pk_sw_cache_parts"),
    comment="The parts of call steps' cached answers.",
)
