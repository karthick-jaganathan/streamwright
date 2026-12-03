#!/usr/bin/env python
# /*************************************************************************
# * Copyright 2025 Karthick Jaganathan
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

"""The JSON Schemas (draft-07) of sources and stream files, for editor autocomplete."""

from collections.abc import Mapping
from types import MappingProxyType

from streamwright.core.validation.job_parts import extend_schema
from streamwright.core.validation.vocabulary import (
    API_KEY_LOCATIONS,
    AUTH_TYPES,
    BACKOFF_TYPES,
    BATCH_SIZE,
    COMPRESSIONS,
    DOWNLOAD_FORMATS,
    DURATION_PATTERN,
    ERROR_POLICIES,
    HTTP_METHODS,
    INPUT_TYPES,
    KIND,
    LIST_ITEM_TYPES,
    MEMORY_LIMIT_PATTERN,
    NAME_PATTERN,
    PAGINATOR_IN_LOCATIONS,
    PAGINATOR_TYPES,
    PARAMS_ENCODING_TYPES,
    PARTITION_RECORD_KEYS,
    PARTITION_STREAM_KEYS,
    PARTITION_VALUES_KEYS,
    REQUEST_COLUMNS,
    REQUEST_PARTITION_RECORD_KEYS,
    REQUEST_PARTITION_SOURCE_KEYS,
    REQUEST_PARTITION_VALUES_KEYS,
    REQUIRED_STREAM_KEYS,
    REQUIRED_TOP_LEVEL_KEYS,
    TRANSFORM_KEYS,
    TRANSFORM_MODES,
)

_MERGE_KEY = "<<"  # YAML merge key, as an editor in YAML 1.2 mode sees `<<: *anchor`
_STR = MappingProxyType({"type": "string"})
_DURATION = MappingProxyType({"type": "string", "pattern": DURATION_PATTERN, "description": "e.g. 15s, 30m, 1h, 7d"})
_DAYS = MappingProxyType({"type": "string", "pattern": r"^[0-9]+d$", "description": "whole days, e.g. 0d, 3d"})
_WINDOW = MappingProxyType({"type": "string", "pattern": r"^0*[1-9][0-9]*d$",
                            "description": "whole days, at least 1d, e.g. 1d, 7d"})
_NAME = MappingProxyType({"type": "string", "pattern": NAME_PATTERN})
_REQUEST_KINDS = ("operation", "async_job")        # a request item has exactly one
_FROM = MappingProxyType(dict(_NAME, description="An earlier request of this stream (fields are dotted paths in its "
                                                 "records) or a step of this stream (fields are its columns)."))
_BATCH = MappingProxyType({"type": "integer", "minimum": 1, "description": "One request per list of up to N distinct "
                                                                          "values: the partition's name holds the list "
                                                                          "(e.g. for GAQL `IN`)."})
_START_DATE = MappingProxyType({"type": "string",
                                "pattern": r"^(?:today|-?[0-9]+d|[0-9]{4}-[0-9]{2}-[0-9]{2}|.*\{\{.*\}\}.*)$"})
_VALUES = MappingProxyType({"anyOf": [{"type": "array"}, {"type": "string", "pattern": r"\{\{"}],
                            "description": "A list, or a reference to one such as \"{{ config.ids }}\"."})
_TIMEOUT = MappingProxyType({"anyOf": [{"type": "number", "exclusiveMinimum": 0}, _DURATION],
                             "description": "Seconds (a positive number) or a duration such as 30s."})
_INPUT_DEFAULT_TYPES = MappingProxyType({
    "string": {"type": ["string", "null"]}, "integer": {"type": ["integer", "null"]},
    "number": {"type": ["number", "null"]}, "boolean": {"type": ["boolean", "null"]},
    "date": {"anyOf": [_START_DATE, {"type": "null"}]}, "list": {"type": ["array", "null"]},
})


def _ref(name):
    return {"$ref": "#/definitions/%s" % name}


def _obj(properties, required=(), description=None):
    properties = dict(properties, **{_MERGE_KEY: {}})
    schema = {"type": "object", "properties": properties, "additionalProperties": False}
    if required:
        schema["required"] = list(required)
    if description:
        schema["description"] = description
    return schema


def _enum(values, description=None):
    schema = {"enum": list(values)}
    if description:
        schema["description"] = description
    return schema


def _dispatch(options, key="type"):
    """{key: name} selects options[name]."""
    return {
        "type": "object",
        "required": [key],
        "properties": {key: _enum(options)},
        "allOf": [{"if": {"properties": {key: {"const": name}}, "required": [key]}, "then": schema}
                  for name, schema in options.items()],
    }


def _definitions():
    definitions = {
        "input": dict(_obj({
            "type": _enum(INPUT_TYPES),
            "items": _enum(LIST_ITEM_TYPES, "Item type of a `list` input."),
            "required": {"type": "boolean", "description": "Default true."},
            "default": {"description": "Dates accept offsets from today, e.g. -30d."},
            "description": _STR,
            "enum": {"type": "array", "minItems": 1, "description": "The values it accepts (a list: each item)."},
            "pattern": {"type": "string", "description": "A regular expression a text value matches in full."},
            "minimum": {"type": "number"},
            "maximum": {"type": "number"},
            "max_length": {"type": "integer", "minimum": 1, "description": "The longest text value."},
        }, required=("type",), description="One input: its type, whether it is required, its default and the values "
                                           "it accepts."), allOf=[
            {"if": {"properties": {"type": {"const": name}}, "required": ["type"]},
             "then": {"properties": {"default": schema},
                      **({"required": ["items"]} if name == "list" else {})}}
            for name, schema in _INPUT_DEFAULT_TYPES.items()
        ]),
        "inputs": {"type": ["object", "null"], "propertyNames": _NAME, "additionalProperties": _ref("input"),
                   "description": "Inputs by name: spec.config (values given with --set) or spec.secrets "
                                  "(STREAMWRIGHT_SECRET_<NAME> or --secrets)."},
        "rate_limit": _obj({"requests": {"type": "integer", "minimum": 1}, "per": _DURATION,
                            "shared_by": {"type": ["string", "integer"],
                                          "description": "One limiter for everything a run does through this "
                                                         "connector with the same value (its fan-out passes, "
                                                         "steps and outputs), e.g. {{ config.account_id }}."}},
                           required=("requests", "per"), description="At most `requests` requests every `per`, "
                                                                     "e.g. 10 per 1s."),
        "retry": _obj({
            "codes": {"type": "array", "items": {"type": ["integer", "string"]},
                   "description": "HTTP status codes or provider error codes."},
            "max_attempts": {"type": "integer", "minimum": 1},
            "backoff": _enum(BACKOFF_TYPES),
            "max_delay": _DURATION,
        }, description="Which failures are tried again (HTTP status or provider error codes), how often, and the "
                       "wait between tries."),
        "http_request": dict(_obj({
            "path": _STR, "method": _enum(HTTP_METHODS), "params": {"type": "object"},
            "headers": {"type": "object", "additionalProperties": _STR}, "json": {},
            "params_encoding": _enum(PARAMS_ENCODING_TYPES),
            "records": _ref("records"), "paginator": _ref("paginator"),
        }, required=("path",), description="An HTTP request: its path (after http.base_url), method, params, headers "
                                           "and JSON body, and how its records and pages are read."), allOf=[{
            "if": {"properties": {"params_encoding": {"const": "plain"}}, "required": ["params_encoding"]},
            "then": {"properties": {"params": {"additionalProperties": {
                "not": {"type": ["object", "array"]}}}}},
        }]),
        "call": _obj({"service": _STR, "method": _STR, "arguments": {"type": "object"}, "records": _ref("records")},
                     required=("method",), description="A call of the auth.provider connector's client."),
        "operation": {"oneOf": [_ref("call"), _ref("http_request")],
                      "description": "What a request invokes: a call (service, method, arguments) of an SDK "
                                     "connector, or an HTTP request (path, method, params, ...)."},
        "job_request": _obj({"operation": _ref("operation")}, required=("operation",),
                            description="A step of an async job (its submit or its results): the operation it "
                                        "invokes."),
        "poll_operation": {"oneOf": [
            _obj({"service": _STR, "method": _STR, "arguments": {"type": "object"}}, required=("method",)),
            _obj({"path": _STR, "method": _enum(HTTP_METHODS), "params": {"type": "object"},
                  "headers": {"type": "object", "additionalProperties": _STR}, "json": {},
                  "params_encoding": _enum(PARAMS_ENCODING_TYPES)}, required=("path",))],
            "description": "The status check: a call (service defaults to the submit's) or an HTTP request."},
        "poll_condition": _obj({"path": _STR, "equals": {}, "in": {"type": "array"}}, required=("path",),
                               description="A test of the status response: the value at `path` equals a value, or "
                                           "is in a list."),
        "async_job": {
            "type": "object",
            "properties": {
                "submit": _ref("job_request"),
                "poll": _obj({
                    "operation": _ref("poll_operation"),
                    "every": _DURATION, "timeout": _DURATION,
                    "done_when": _ref("poll_condition"), "fail_when": _ref("poll_condition"),
                }, required=("operation", "every", "timeout", "done_when")),
                "download": _obj({"url": _STR, "format": _enum(DOWNLOAD_FORMATS), "compression": _enum(COMPRESSIONS)},
                                 required=("url", "format")),
                "results": _ref("job_request"),
            },
            "required": ["submit", "poll"],
            "oneOf": [{"required": ["download"]}, {"required": ["results"]}],
            "additionalProperties": False,
            "description": "A report-style request: submit a job, poll its status until it is done, then download its "
                           "file or read its results.",
        },
        "request_item": {"type": "object", "properties": {
            "name": _NAME,
            "operation": _ref("operation"),
            "async_job": _ref("async_job"),
            "partitions": {"type": "array", "minItems": 1, "items": _ref("request_partition")},
            "records": dict(_ref("records"), description="Where an async job's downloaded json holds its records."),
            _MERGE_KEY: {},
        }, "required": ["name"], "additionalProperties": False,
            "description": "One named request of a stream (an operation or an async job): its rows are a table of "
                           "the stream's SQL.",
            "dependencies": {"records": {"required": ["async_job"],
                                         "properties": {"async_job": {"required": ["download"]}}}}, "oneOf": [
            {"required": [kind], "not": {"anyOf": [{"required": [other]} for other in _REQUEST_KINDS if other != kind]}}
            for kind in _REQUEST_KINDS
        ]},
        "paginator": dict(_dispatch({
            "none": _obj({"type": {}}),
            "offset": _obj({"type": {}, "offset_param": _STR, "limit_param": _STR,
                            "page_size": {"type": "integer", "minimum": 1},
                            "start": {"type": "integer", "minimum": 0},
                            "total_path": _STR,
                            "in": _enum(PAGINATOR_IN_LOCATIONS)},
                           required=PAGINATOR_TYPES["offset"]["required"]),
            "cursor": {"anyOf": [
                _obj({"type": {}, "token_path": _STR, "param": _STR,
                      "has_more_path": _STR, "in": _enum(PAGINATOR_IN_LOCATIONS)},
                     required=("token_path", "param")),
                _obj({"type": {}, "next_url_path": _STR,
                      "has_more_path": _STR, "in": _enum(PAGINATOR_IN_LOCATIONS)},
                     required=("next_url_path",)),
            ]},
            "page_number": _obj({"type": {}, "page_param": _STR, "page_size": {"type": "integer", "minimum": 1},
                                 "size_param": _STR, "start": {"type": "integer", "minimum": 0},
                                 "total_pages_path": _STR,
                                 "in": _enum(PAGINATOR_IN_LOCATIONS)},
                                required=("page_param",)),
            "link_header": _obj({"type": {}}),
        }), description="How a request reads every page, by `type`: none, offset, cursor, page_number or "
                        "link_header."),
        "partition": {"description": "The stream runs once per partition: per listed value, per value of a parent "
                                     "stream's field, or per distinct combination of a parent's fields.", "oneOf": [
            _obj({"name": _NAME, "values": _VALUES}, required=PARTITION_VALUES_KEYS),
            _obj({"name": _NAME, "from_stream": _STR, "field": _STR}, required=PARTITION_STREAM_KEYS),
            _obj({"from_stream": _STR, "fields": {"type": "array", "items": _NAME, "minItems": 1, "uniqueItems": True}},
                 required=PARTITION_RECORD_KEYS, description="One partition per distinct combination of these "
                                                             "fields in the parent's records, named after them."),
        ]},
        "request_partition": {"description": "A request runs once per partition: per listed value, per value of "
                                             "an earlier request's or step's field, or per combination of fields; "
                                             "see batch_size.", "oneOf": [
            _obj({"name": _NAME, "values": _VALUES, BATCH_SIZE: _BATCH},
                 required=REQUEST_PARTITION_VALUES_KEYS),
            _obj({"name": _NAME, "from": _FROM, "field": _STR, BATCH_SIZE: _BATCH},
                 required=REQUEST_PARTITION_SOURCE_KEYS),
            _obj({"from": _FROM, "fields": {"type": "array", "items": _NAME, "minItems": 1, "uniqueItems": True},
                  BATCH_SIZE: dict(_BATCH, description="One request per list of up to N distinct values of the one "
                                                       "field that is not a stream partition, which names the list "
                                                       "(the stream partition fields keep the partition's rows).")},
                 required=REQUEST_PARTITION_RECORD_KEYS, description="One request partition per distinct "
                                                                     "combination of these fields."),
        ]},
        "incremental": _obj({"cursor_field": _STR, "start": _START_DATE, "window": _WINDOW, "lookback": _DAYS},
                            required=("cursor_field", "start"),
                            description="Incremental reads by date: the cursor field, the first run's start, the "
                                        "window each read covers and the days read again (lookback)."),
        "records": _obj({"path": _STR, "explode": _STR},
                        description="Where a response holds its records: the dotted `path` of the list; `explode`: a "
                                    "list field whose items become records (keeping the parent's other fields)."),
        "transform": _obj({
            "mode": _enum(TRANSFORM_MODES, "page: the steps run on each page of the stream's one request; run: the "
                                           "requests and steps run in dependency order over all of the run's rows, "
                                           "then the exports are written."),
            "steps": {"type": "array", "minItems": 1, "items": _ref("step")},
        }, required=TRANSFORM_KEYS, description="Named SQL steps that shape the stream's requests."),
        "step": _obj({
            "name": _NAME,
            "select": {"type": "string", "minLength": 1,
                       "description": "One DuckDB SELECT over the stream's request tables (columns record, "
                                      "partition, config: JSON; window_start, window_end, today: DATE) and earlier "
                                      "steps; `$name` reads spec.config.<name>."},
            "description": _STR,
        }, required=("name", "select"), description="One SQL step: a DuckDB SELECT whose result is a table named "
                                                    "after the step."),
        "export": _obj({
            "step": _NAME,
            "primary_key": {"type": "array", "items": _STR, "minItems": 1},
            "description": _STR,
            "file_name": {"type": "string", "minLength": 1,
                          "description": "The export's file inside a file output's directory (folders allowed), a "
                                         "template with {{ export }}, {{ source }}, {{ today }}, {{ timestamp }} and "
                                         "{{ config.NAME }}; --file-name replaces it."},
        }, required=("step",), description="One output of a stream: the step whose rows it writes, their primary key "
                                           "and its file name."),
        "runtime": _obj({
            "threads": {"type": "integer", "minimum": 1, "description": "DuckDB threads for the SQL (default 1)."},
            "memory_limit": {"type": "string", "pattern": MEMORY_LIMIT_PATTERN,
                             "description": "DuckDB's memory limit, e.g. 512MB, 4GB or 80% (default 1GB)."},
        }, description="The DuckDB the streams' SQL runs in (a stream's own runtime replaces source.yaml's, key by "
                       "key)."),
        "stream": _obj({
            "kind": {"type": "string", "enum": ["stream"], "description": "Optional in a stream file."},
            "name": dict(_NAME, description="The stream's name (a stream file's name is its file name)."),
            "description": dict(_STR, description="What the stream reads."),
            "partitions": {"type": "array", "minItems": 1, "items": _ref("partition"),
                           "description": "The stream runs once per partition."},
            "incremental": _ref("incremental"),
            "requests": {"type": "array", "minItems": 1, "items": _ref("request_item"),
                         "description": "Named requests: the raw rows of each one are a table of the stream's SQL, "
                                        "named after it (columns %s)." % ", ".join(REQUEST_COLUMNS)},
            "transform": _ref("transform"),
            "export": {"type": "object", "minProperties": 1, "propertyNames": _NAME,
                       "additionalProperties": _ref("export"),
                       "description": "The stream's outputs: each export is an output table with the rows of one "
                                      "step."},
            "on_partition_error": _enum(ERROR_POLICIES, "A partition that fails: fail the stream, skip it (the run "
                                                        "is partial) or warn (left out, with a warning)."),
            "policy": _obj({"retry": _ref("retry"), "rate_limit": _ref("rate_limit"), "timeout": _TIMEOUT,
                            "on_error": _enum(ERROR_POLICIES)},
                           description="The stream's retry, rate limit, timeout and on_error (replacing the "
                                       "source's)."),
            "runtime": _ref("runtime"),
        }, required=REQUIRED_STREAM_KEYS, description="One stream: its requests, partitions, incremental reads, SQL "
                                                      "transform and exports."),
    }
    auth_fields = {"token_url": _STR, "client_id": _STR, "client_secret": _STR, "refresh_token": _STR,
                   "scopes": {"type": "array", "items": _STR}, "name": _STR, "value": _STR,
                   "in": _enum(API_KEY_LOCATIONS), "token": _STR, "username": _STR, "password": _STR}
    builtin_auth = {name: _obj(dict([("type", {})] + [(k, auth_fields[k]) for k in
                                                          keys["required"] + keys["optional"]]),
                                    required=keys["required"])
                        for name, keys in AUTH_TYPES.items()}
    definitions["auth"] = {
        "type": "object",
        "description": "How requests sign in: a built-in HTTP scheme by `type` (%s), or an installed connector "
                       "(`provider`)." % ", ".join(AUTH_TYPES),
        "if": {"required": ["provider"]},
        "then": {"properties": {"provider": _STR},
                 "description": "Connector provider; its keys are defined by the connector."},
        "else": _dispatch(builtin_auth),
    }
    return definitions


def _plain(schema):
    """A schema with its shared fragments (read-only mappings) copied into plain dicts, ready for JSON."""
    if isinstance(schema, Mapping):
        return {key: _plain(value) for key, value in schema.items()}
    if isinstance(schema, list):
        return [_plain(value) for value in schema]
    return schema


def json_schema():
    """JSON Schema (draft-07) for `kind: source` documents, for editor autocomplete."""
    return extend_schema(_plain({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "StreamWright source configuration",
        "description": "A source with streams. Generated by `streamwright validate --export-schema`; run "
                       "`streamwright validate` for the full set of checks (references, connectors and each step's "
                       "`select`, compiled by DuckDB).",
        "type": "object",
        "properties": {
            "version": {"enum": [1, "1", "1.0"], "description": "Optional; omitting it means the current format."},
            "kind": {"const": KIND, "description": "Always %s." % KIND},
            "name": dict(_NAME, description="The source's name: letters, digits and _, not starting with a digit."),
            "description": dict(_STR, description="What the source reads."),
            "timezone": dict(_STR, description="The time zone of `today`, relative dates, incremental windows and "
                                                "dates in file paths: an IANA name (default UTC), or "
                                                "{{ config.NAME }} to take it from a config input."),
            "spec": _obj({"config": _ref("inputs"), "secrets": _ref("inputs")},
                         description="The source's inputs: config (values) and secrets (credentials)."),
            "auth": _ref("auth"),
            "http": _obj({
                "base_url": _STR,
                "headers": {"type": "object", "additionalProperties": _STR},
                "paginator": _ref("paginator"),
                "records": _ref("records"),
                "params_encoding": _enum(PARAMS_ENCODING_TYPES),
            }, description="HTTP defaults of every request: base URL, headers, paginator, records and params "
                           "encoding."),
            "policy": _obj({"retry": _ref("retry"), "rate_limit": _ref("rate_limit")},
                           description="Defaults of every request of the source (a stream's `policy` replaces them)."),
            "export": _obj({
                "file_name": {"type": "string", "minLength": 1,
                              "description": "The default file-name template of every export of the source (an "
                                             "export's own `file_name` replaces it)."},
            }, description="Defaults of every export of the source."),
            "macros": {"type": "array", "minItems": 1, "items": {"type": "string", "minLength": 1},
                       "description": "The .sql files of CREATE MACRO statements its steps call by name, relative "
                                      "to the source's folder."},
            "runtime": _ref("runtime"),
            "streams": {"type": "array", "minItems": 1, "items": _ref("stream"),
                        "description": "The streams, inline (a source folder holds them as streams/<name>.yaml)."},
        },
        # not `streams`: the source.yaml of a source folder has none (`streamwright validate` checks the folder)
        "required": [key for key in REQUIRED_TOP_LEVEL_KEYS if key != "streams"],
        "patternProperties": {"^x-": {}},
        "additionalProperties": False,
        "definitions": _definitions(),
    }))


def stream_json_schema():
    """JSON Schema (draft-07) for the stream files of source folders (streams/<name>.yaml), for editor autocomplete."""
    definitions = _definitions()
    stream = definitions["stream"]
    return _plain({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "StreamWright source stream",
        "description": "One stream of a source folder: streams/<name>.yaml, where the file name is the stream name. "
                       "Generated by `streamwright validate --export-schema`; run `streamwright validate` on the "
                       "folder for the full set of checks.",
        "type": "object",
        "properties": {key: value for key, value in stream["properties"].items() if key != "name"},
        "required": [key for key in stream["required"] if key != "name"],
        "additionalProperties": False,
        "definitions": definitions,
    })
