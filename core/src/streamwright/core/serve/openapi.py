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
The OpenAPI document of a caller's jobs: each job's request schema from its settable spec.config and spec.input, its
description, the response outputs it returns and the files it offers; jobs grouped by the name before their first
`.` (google_ads.campaigns.create: google_ads).
"""

from types import MappingProxyType

from streamwright.core.serve.rules import response_outputs

__all__ = ["input_schema", "openapi"]

_TYPES = MappingProxyType({"string": {"type": "string"}, "integer": {"type": "integer"},
                           "number": {"type": "number"}, "boolean": {"type": "boolean"},
                           "date": {"type": "string", "format": "date"}})
_CONSTRAINTS = MappingProxyType({"enum": "enum", "pattern": "pattern", "minimum": "minimum", "maximum": "maximum",
                                 "max_length": "maxLength"})
_ERROR = MappingProxyType({"type": "object", "required": ["status", "code", "message", "request_id"],
                           "properties": {"status": {"const": "error"}, "code": {"type": "string"},
                                          "message": {"type": "string"}, "request_id": {"type": "string"}}})
_RESPONSE = MappingProxyType({"type": "object", "properties": {
    "rows": {"type": "array", "items": {"type": "object"}}, "total": {"type": "integer"},
    "complete": {"type": "boolean"}, "truncated": {"type": "boolean"}, "reason": {"type": "string"},
    "expired": {"type": "boolean"}}})
_DOWNLOAD = MappingProxyType({"type": "object", "properties": {
    "format": {"type": "string"}, "compression": {"type": ["string", "null"]}, "rows": {"type": ["integer", "null"]},
    "expired": {"type": "boolean"}, "files": {"type": "array", "items": {"type": "object", "properties": {
        "name": {"type": "string"}, "bytes": {"type": "integer"}, "url": {"type": "string"},
        "expires_at": {"type": "string"}, "location": {"type": "string"}}}}}})
_RUN = MappingProxyType({"type": "object", "properties": {
    "run_id": {"type": "string"}, "job": {"type": "string"}, "request_id": {"type": "string"},
    "status": {"enum": ["queued", "running", "succeeded", "failed"]}, "attempts": {"type": "integer"},
    "result": {"type": ["object", "null"], "properties": {
        "responses": {"type": "object", "additionalProperties": dict(_RESPONSE)},
        "downloads": {"type": "object", "additionalProperties": dict(_DOWNLOAD)}}},
    "error": {"type": "object"}}})


def input_schema(definition):
    """The JSON schema of one input (a spec.config input or a spec.input column)."""
    definition = definition or {}
    kind = definition.get("type", "string")
    item = dict(_TYPES.get(definition.get("items", "string") if kind == "list" else kind, _TYPES["string"]))
    item.update({target: definition[source] for source, target in _CONSTRAINTS.items() if source in definition})
    schema = {"type": "array", "items": item} if kind == "list" else item
    if definition.get("description"):
        schema["description"] = definition["description"]
    return schema


def _request(served):
    properties = {"set": {"type": "object", "additionalProperties": False, "properties": {
        name: input_schema(served.config[name]) for name in sorted(served.settable)},
        "required": sorted(name for name in served.settable if (served.config[name] or {}).get("required", True)
                           and (served.config[name] or {}).get("default") is None)},
        "options": {"type": "object", "additionalProperties": False, "properties": {"async": {"type": "boolean"}}}}
    required = []
    if served.input is not None:
        columns = served.input["columns"]
        properties["input"] = {"type": "array", "maxItems": int(served.input["max_rows"]), "items": {
            "type": "object", "additionalProperties": served.input.get("unknown_columns") == "drop",
            "properties": {name: input_schema(column) for name, column in sorted(columns.items())},
            "required": sorted(name for name, column in columns.items() if (column or {}).get("required"))}}
        required.append("input")
    return {"type": "object", "additionalProperties": False, "properties": properties, "required": required}


def _responses(*codes):
    found = {"200": {"description": "the run ended", "content": {"application/json": {"schema": dict(_RUN)}}},
             "202": {"description": "the run is queued or running: poll its Location",
                     "content": {"application/json": {"schema": dict(_RUN)}}}}
    shown = {code: found[code] for code in codes if code in found}
    shown["default"] = {"description": "an error", "content": {"application/json": {"schema": dict(_ERROR)}}}
    return shown


def _described(served):
    """The run operation's description: the job's, its response outputs and its downloads."""
    lines = [served.job.get("description") or ""]
    returned = [output for _, output in response_outputs(served.job)]
    if returned:
        lines.append("Responses (result.responses): " + "; ".join(
            "%s%s" % (output["name"], ": %s" % output["description"] if output.get("description") else "")
            for output in returned))
    if served.downloads:
        lines.append("Downloads (result.downloads, via %s): %s" % (served.entry.downloads.via, ", ".join(
            "%s (%s)" % (name, target.format) for name, target in sorted(served.downloads.items()))))
    return "\n\n".join(line for line in lines if line)


def _paths(served):
    name = served.entry.name
    tags = [name.split(".", 1)[0]]
    body = {"required": True, "content": {"application/json": {"schema": _request(served)}}}
    run = {"summary": "run %s (duckdb run)" % name, "operationId": "run_%s" % name, "requestBody": body,
           "responses": _responses("200", "202"), "tags": tags, "description": _described(served)}
    run["parameters"] = [{"name": "Idempotency-Key", "in": "header", "required": served.applies,
                          "schema": {"type": "string", "maxLength": 128}}]
    return {
        "/v1/jobs/%s/runs" % name: {"post": run},
        "/v1/jobs/%s/validate" % name: {"post": {"summary": "validate %s (duckdb validate)" % name,
                                                 "operationId": "validate_%s" % name, "requestBody": body,
                                                 "responses": _responses(), "tags": tags}},
        "/v1/jobs/%s/plan" % name: {"get": {"summary": "plan of %s" % name, "operationId": "plan_%s" % name,
                                            "responses": _responses(), "tags": tags}},
        "/v1/jobs/%s/status" % name: {"get": {"summary": "latest runs of %s" % name,
                                              "operationId": "status_%s" % name, "responses": _responses(),
                                              "tags": tags}},
    }


def openapi(jobs, authenticated):
    """OpenAPI 3.1 of `jobs` (ServedJob)."""
    paths = {"/v1/runs/{run_id}": {"get": {"summary": "a run", "operationId": "get_run", "parameters": [
        {"name": "run_id", "in": "path", "required": True, "schema": {"type": "string"}}],
        "responses": _responses("200")}}}
    if any(served.downloads and served.entry.downloads.via == "stream" for served in jobs):
        paths["/v1/runs/{run_id}/downloads/{output}/{part}"] = {"get": {
            "summary": "one file of a run's download output", "operationId": "get_download", "parameters": [
                {"name": key, "in": "path", "required": True, "schema": {"type": "string"}}
                for key in ("run_id", "output", "part")],
            "responses": {"200": {"description": "the file's bytes, as written",
                                  "content": {"application/octet-stream": {"schema": {"type": "string",
                                                                                      "format": "binary"}}}},
                          "default": {"description": "an error (410: no longer offered)",
                                      "content": {"application/json": {"schema": dict(_ERROR)}}}}}}
    for served in jobs:
        paths.update(_paths(served))
    document = {"openapi": "3.1.0", "info": {"title": "StreamWright jobs", "version": "1"}, "paths": paths}
    if authenticated:
        document["components"] = {"securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}}}
        document["security"] = [{"bearer": []}]
    return document
