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

"""The run summary file (--summary FILE), and the run's response rows (--response FILE)."""


import json
import os
import sys
import tempfile

LOG_SUMMARY = "-"  # a bare --summary: the summary as a log line


def log_summary(logger, summary):
    """The run summary as one INFO log line of compact JSON (event `run_summary`), on the command's log handlers."""
    logger.info("run summary: %s", json.dumps(summary, separators=(",", ":"), default=str),
                extra={"event": "run_summary"})


def summary_problem(path, flag="--summary"):
    """Why `flag` FILE cannot be written (checked before a run starts), or None ("-": not a file)."""
    if not path or path == LOG_SUMMARY:
        return None
    if os.path.isdir(path):
        return "%s %s is a folder" % (flag, path)
    folder = os.path.dirname(os.path.abspath(path))
    if not os.path.isdir(folder):
        return "%s %s: the folder %s does not exist" % (flag, path, folder)
    return None


def write_summary(path, summary):
    """Writes the run summary as JSON to `path`, atomically (a temporary file in its folder, then renamed)."""
    write_text(path, json.dumps(summary, indent=2, default=str) + "\n")


def write_responses(path, responses):
    """
    --response FILE: every row of the run's response outputs as one JSON line, {"output": NAME, "row": {...}}, in
    output-name order; to FILE atomically, or to stdout for "-".
    """
    text = "".join(json.dumps({"output": name, "row": row}, default=str) + "\n"
                   for name, entry in sorted(responses.items()) for row in entry["rows"])
    if path == LOG_SUMMARY:
        sys.stdout.write(text)
        sys.stdout.flush()
    else:
        write_text(path, text)


def write_text(path, text):
    """Writes `text` to `path` atomically (a temporary file in its folder, then renamed)."""
    folder = os.path.dirname(os.path.abspath(path))
    descriptor, temporary = tempfile.mkstemp(prefix="." + os.path.basename(path) + ".", suffix=".part", dir=folder)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            stream.write(text)
        os.replace(temporary, path)
    except BaseException:
        if os.path.exists(temporary):
            os.remove(temporary)
        raise
