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

"""DuckDB-parser-backed SQL reference analysis shared by source and job planners."""

import json

import duckdb

# functions that read or change the connection's settings or logs: a source's steps and a macro's body may not call
# them, nor a built-in macro that runs a subquery, which could read other table functions (denied_functions)
DENIED_FUNCTIONS = ("current_setting", "getvariable", "getenv", "enable_logging", "disable_logging",
                    "truncate_duckdb_logs", "write_log", "query", "query_table")


class SqlAnalysisError(ValueError):
    """A query could not be parsed for table reads."""


def denied_functions(connection):
    """DENIED_FUNCTIONS and the built-in macros of `connection` that run a subquery (call it before making any)."""
    return set(DENIED_FUNCTIONS) | {row[0] for row in connection.execute(
        "SELECT DISTINCT function_name FROM duckdb_functions() WHERE function_type = 'macro' "
        "AND regexp_matches(macro_definition, '\\b(select|from)\\b', 'i')").fetchall()}


def clear_proxy(connection):
    """Blanks DuckDB's HTTP proxy settings, which it fills from HTTP_PROXY and the like: SQL must not read them."""
    for name in ("http_proxy", "http_proxy_username", "http_proxy_password"):
        connection.execute("SET %s = ''" % name)


def query_references(tree):
    """References in a serialized DuckDB parse tree, preserving qualified-table markers."""
    found = {"tables": set(), "ctes": set(), "table_functions": set(), "functions": set(), "parameters": []}

    def walk(node):
        if isinstance(node, dict):
            if node.get("type") == "BASE_TABLE" and "table_name" in node:
                qualified = bool(node.get("schema_name") or node.get("catalog_name"))
                found["tables"].add(("." if qualified else "") + str(node["table_name"]).lower())
            elif node.get("type") == "TABLE_FUNCTION":
                found["table_functions"].add(str((node.get("function") or {}).get("function_name")).lower())
            if node.get("class") == "FUNCTION" and node.get("function_name"):
                found["functions"].add(str(node["function_name"]).lower())
            if node.get("class") == "PARAMETER":
                found["parameters"].append(str(node.get("identifier")))
            cte_map = node.get("cte_map")
            if isinstance(cte_map, dict):
                found["ctes"].update(str(entry.get("key")).lower() for entry in cte_map.get("map") or [])
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(tree)
    return found


def sql_table_reads(sql):
    """Lower-case unqualified base tables read by a query, excluding CTE names."""
    with duckdb.connect() as con:
        tree = json.loads(con.execute("SELECT json_serialize_sql($sql)", {"sql": sql}).fetchone()[0])
    if tree.get("error"):
        raise SqlAnalysisError("cannot read the query: %s" % tree.get("error_message", "not a SELECT"))
    refs = query_references(tree)
    return {name for name in refs["tables"] - refs["ctes"] if not name.startswith(".")}
