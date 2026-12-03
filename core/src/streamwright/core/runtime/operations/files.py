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
The file operations of object stores: `object.read` and `object.write`, with the union of the arguments the engines
know. The engines' EngineCapabilities say which of them each engine takes.
"""

from typing import Final

from streamwright.core.runtime.contract import Field, Operation, OperationKind

__all__ = ["NO_QUERY", "READ", "READ_FORMATS", "READ_PATH", "WRITE", "WRITE_FORMATS", "WRITE_MODES"]

READ_FORMATS: Final = ("auto", "csv", "tsv", "json", "jsonl", "parquet")
WRITE_FORMATS: Final = ("csv", "tsv", "json", "jsonl", "parquet")
WRITE_MODES: Final = ("error", "overwrite", "append")
# no `?` (a URL's query could carry connection settings), `%`, `#` or backslash in a path
NO_QUERY: Final = r"^[^?%#\\]*$"
# a read's path may also hold `%` in a date placeholder's format ({day:%Y%m%d}: streamwright.core.jobs.path_windows);
# a `{` opens a placeholder or, with no `}` to close one, is a character: one way to match, so in linear time
READ_PATH: Final = r"^(?:[^?%#\\{]|\{[^{}?#\\]*\}|\{(?![^{}?#\\]*\}))*$"
_PATH: Final = "a URL of the connection's scheme or a key relative to the first root"

READ: Final = Operation(
    service="object",
    method="read",
    kind=OperationKind.READ,
    description="Read csv, tsv, json, jsonl and parquet files inside the connection's roots.",
    arguments=(
        Field("path", ("string", "list"), required=True, item_type="string", pattern=READ_PATH,
              description=_PATH + "; a glob; or a list of them. May hold {today}, {day}, {hour} and {folder} "
                                  "placeholders (see days, hours, folders)"),
        Field("format", "string", default="auto", choices=READ_FORMATS, description="auto: by extension"),
        Field("options", "mapping", description="the format's reader options (delimiter, header, columns, ...)"),
        Field("on_missing", "string", choices=("skip", "error"),
              description="a path that matches nothing: skip it with a warning, or fail (default: skip; DuckDB jobs: "
                          "as before, a plain read fails and one with columns or path_pattern skips it). A date "
                          "window's or folders' path that matches nothing is always just empty"),
        Field("days", "mapping",
              description="{last: N}: {day:FORMAT} in `path` is each of the last N calendar days, today included"),
        Field("hours", "mapping",
              description="{last: N}: {hour:FORMAT} in `path` is each of the last N hours, this hour included"),
        Field("folders", "mapping",
              description="{newest: N, match: REGEX}: {folder} in `path` is each of the N folders there whose names "
                          "sort last (optionally only names fully matching `match`)"),
        Field("timezone", "string",
              description="the time zone of the path's dates ({today}, {day}, {hour}): an IANA name; default: the "
                          "job's runtime.timezone, or the source's timezone (UTC)"),
        Field("match", "string", description="a regex the keys below the folder `path` must fully match"),
        Field("recursive", "boolean", default=False, description="with match: sub-folders too"),
        Field("schema_mode", "string", default="by_name", choices=("by_name", "strict"),
              description="files whose columns differ: union them by name, or reject them"),
        Field("columns", ("string", "list", "mapping"),
              description="header-to-canonical column rules (typed), optionally keyed by a path variable"),
        Field("column_groups", "list", item_type="mapping",
              description="fold the columns a pattern matches into one typed map column"),
        Field("vocabulary", ("string", "list"), description="the canonical columns and types"),
        Field("on_unmapped_column", "string", default="warn", choices=("ignore", "warn", "reject"),
              description="a column no rule of `columns` maps"),
        Field("path_pattern", "string", description="a regex whose named groups become columns"),
        Field("row_index", ("boolean", "string", "mapping"), description="a per-file row number"),
        Field("on_mismatch", "string", default="error", choices=("skip", "error"),
              description="a file of an unknown format or that matches no schema: skip it, or fail"),
        Field("row_errors", "boolean", default=False,
              description="add a _row_errors column instead of failing on bad rows"),
        Field("inject_path_vars", "boolean", default=True, description="add path_pattern's named groups as columns"),
    ),
)

WRITE: Final = Operation(
    service="object",
    method="write",
    kind=OperationKind.WRITE,
    idempotent=False,
    description="Write a step's rows as files under a path inside the connection's roots.",
    arguments=(
        Field("path", "string", required=True, pattern=NO_QUERY, description=_PATH + " (a folder with split_by)"),
        Field("format", "string", required=True, choices=WRITE_FORMATS,
              description="json and jsonl both write one JSON object per line"),
        Field("mode", "string", default="error", choices=WRITE_MODES,
              description="error: refuse to write over existing files; overwrite: replace them; append: add files"),
        Field("options", "mapping", description="the format's writer options"),
        Field("split_by", "list", item_type="string", description="one file per distinct value combination"),
        Field("layout", "string", description="the folders of a split, e.g. {client_id}/dt={event_date:%Y-%m-%d}"),
        Field("file_name", "string", description="the file name of a split, e.g. {client_id}_{today}.csv"),
        Field("partition_by", "list", item_type="string", description="Hive-style folders"),
        Field("single_file", "boolean", default=False, description="coalesce the rows into one file"),
        Field("max_splits", "integer", default=500, description="the most files a split may write"),
        Field("on_exists", "string", default="error", choices=("error", "skip", "overwrite"),
              description="a split file that exists already: fail, keep it, or overwrite it"),
    ),
)
