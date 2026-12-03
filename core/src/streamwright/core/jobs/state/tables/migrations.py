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

"""Table sw_migrations: Migration version history registry and persistent instance identity store; ledger_table
makes the same table for another family of tables (a plug-in's own)."""

from sqlalchemy import BigInteger, Column, PrimaryKeyConstraint, String, Table

from streamwright.core.jobs.state.tables.base import (
    KEY_LEN,
    TIMESTAMP_TYPE,
    created_at_column,
    metadata,
    updated_at_column,
)

__all__ = ["ledger_table", "sw_migrations"]


def ledger_table(name, meta, comment):
    """A table recording a family's applied migrations and its store's identity, named `name`, in MetaData `meta`."""
    return Table(
        name,
        meta,
        Column("version", BigInteger, autoincrement=False, nullable=False,
               comment="Sequential integer migration version number."),
        Column("name", String(KEY_LEN), nullable=False, comment="Descriptive migration identifier name."),
        Column("applied_at", TIMESTAMP_TYPE, nullable=False, comment="Timestamp when the migration was applied."),
        Column("store_id", String(KEY_LEN), nullable=False,
               comment="Persistent unique store identifier UUID for cross-environment coordination."),
        created_at_column(),
        updated_at_column(),
        PrimaryKeyConstraint("version", name="pk_%s" % name),
        comment=comment,
    )


sw_migrations = ledger_table("sw_migrations", metadata,
                             "State database schema migration history and persistent store instance identity.")
