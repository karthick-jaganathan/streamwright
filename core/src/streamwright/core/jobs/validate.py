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
Credential-free validation of job manifests (`validate`, `plan`, the MCP server): config values are resolved,
secret references are checked against spec.secrets but never resolved, and every finding is a
`streamwright.core.validation.Issue`.
"""

import copy
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from streamwright.core.config.inputs import InputError, resolve_inputs
from streamwright.core.jobs.check import check_job
from streamwright.core.jobs.grammar import to_internal
from streamwright.core.jobs.inputs import declared_inputs
from streamwright.core.jobs.locking import check_lease_source, check_lock_source
from streamwright.core.jobs.log_labels import check_log_labels
from streamwright.core.jobs.lookups.picks import split_picks
from streamwright.core.jobs.lookups.rules import check_lookup_drivers, check_lookup_warnings, check_lookups
from streamwright.core.jobs.lookups.work import as_written, translate_work, work_problems
from streamwright.core.jobs.manifest import JobError, load_job, load_job_text, manifest_directory, merge_overlay
from streamwright.core.jobs.payload import check_input
from streamwright.core.jobs.plan import PlanError, build_plan
from streamwright.core.jobs.refs import input_references, resolve
from streamwright.core.validation import Issue
from streamwright.core.validation.checker import ERROR, FILES_NOT_READ, NON_STRICT_CODES, WARNING
from streamwright.core.validation.vocabulary import INPUT_CONSTRAINTS

__all__ = ["JobReport", "dry_run_inputs", "resolve_for_checks", "validate_job", "validate_job_text"]


@dataclass
class JobReport:
    """The verdict on one manifest."""
    valid: bool
    issues: list[Issue] = field(default_factory=list)
    job: dict | None = None                   # config resolved, secret references kept; None if unreadable
    plan: str | None = None                   # the plan's description, when valid

    @property
    def problems(self):
        return [issue for issue in self.issues if issue.severity == ERROR]

    @property
    def run_problems(self):
        """
        What stops a run: the problems, a step or output whose connector is not installed and a database lookup whose
        driver is not (warnings offline).
        """
        return [issue for issue in self.issues if issue.severity == ERROR or issue.code == "driver-not-installed" or (
            issue.code == "connector-not-installed" and issue.path.startswith(("steps", "outputs")))]

    @property
    def warnings(self):
        return [issue for issue in self.issues if issue.severity == WARNING]

    def to_dict(self):
        return {"valid": self.valid, "issues": [issue.to_dict() for issue in self.issues], "job": self.job,
                "plan": self.plan}


_STAND_INS = MappingProxyType({"integer": 0, "number": 0, "boolean": False, "list": []})


def _config_missing(config, name):
    return (config or {}).get(name) is None


def dry_run_inputs(raw, config=None):
    """
    (job, config) of a dry run, whose lookups do not run: a lookup-bound config input not given takes a stand-in of
    its type, its constraints dropped in the job's copy so the stand-in passes. Text stays a `{{ config.NAME }}`
    reference, as in validation: a connector's argument checks (patterns, choices) skip it. A value that picks fan-out
    items is checked, then left out.
    """
    job = copy.deepcopy(raw)
    _, config = split_picks(job, config)
    for name, definition in declared_inputs(job, "config").items():
        if (definition or {}).get("lookup") and _config_missing(config, name):
            for key in INPUT_CONSTRAINTS:
                definition.pop(key, None)
            config[name] = _STAND_INS.get(definition.get("type"), "{{ config.%s }}" % name)
    return job, config


def resolve_for_checks(raw, config=None, *, picks=True):
    """
    (job, problems): spec.config resolved with `config`. A required config input without a value stays a
    `{{ config.* }}` reference, as every `{{ secrets.* }}` reference does: a run supplies it; the values given are
    type-checked. With `picks` (a caller's values, not a pass's), a value for an input bound to a fan-out item picks
    items (lookups.picks) and is checked as such.
    """
    declared = declared_inputs(raw, "config")
    if picks:
        _, config = split_picks(raw, config)
    values = resolve_inputs({name: dict(definition or {}, required=False) for name, definition in declared.items()},
                            dict(config or {}), "config")
    values.update({name: "{{ config.%s }}" % name for name, definition in declared.items()
                   if values[name] is None and (definition or {}).get("required", True)})
    # a lookup fills these at run time: a stand-in of the type keeps SQL that renders them checkable; text stays a
    # reference, which the connector's argument checks (patterns, choices) skip
    values.update({name: _STAND_INS.get((definition or {}).get("type"), "{{ config.%s }}" % name)
                   for name, definition in declared.items()
                   if (definition or {}).get("lookup") and _config_missing(config, name)})
    kept = {name: "{{ secrets.%s }}" % name for name in input_references(raw, "secrets")}
    return resolve(raw, values, kept)


def _spec_path(path):
    """The path of a lookups check's finding: ("lookups" | "config" | "secrets", ...) is under spec."""
    return ".".join(map(str, ("spec", *path) if path and path[0] in ("lookups", "config", "secrets") else path))


def _macro_issues(raw, rules, base_dir, filename):
    """
    The problems of the job's `macros:` files in its engine's SQL (rules.macro_problems), relative to its folder: read
    only when the folder is known (a job given as text or a mapping without one: `files-not-read`). The structure
    check reports the shape, and the key itself for an engine without macros.
    """
    paths = raw.get("macros")
    if rules.macro_problems is None or not (isinstance(paths, list) and paths and all(
            isinstance(path, str) and path.strip() for path in paths)):
        return []
    if base_dir is None:
        return [Issue(WARNING, FILES_NOT_READ, "a job not read from a file has no folder: its macro files are not "
                      "read", filename, "macros")]
    return [Issue(ERROR, "bad-macro", problem.message, problem.file, "", problem.line, 1) if problem.line else
            Issue(ERROR, "bad-macro", "%s: %s" % (problem.file, problem.message), filename, "macros")
            for problem in rules.macro_problems(paths, base_dir)]


def _report(read, rules_for, config, strict, filename, *, picks=True, base_dir=None):
    try:
        written = read()
    except JobError as exc:
        return JobReport(False, [Issue(ERROR, "unreadable", str(exc), filename)])
    raw = translate_work(written)
    told = as_written(written, raw)                  # a finding in the translation, where the manifest has it
    try:
        job, missing = resolve_for_checks(raw, config, picks=picks)
    except InputError as exc:
        return JobReport(False, [Issue(ERROR, "bad-input", told("spec.config", str(exc))[1], filename,
                                       "spec.config")], raw)
    rules = rules_for(job)
    issues = ([Issue(ERROR, "missing-input", text, filename) for text in missing]
              + [Issue(ERROR, "bad-value", text, filename, "runtime.state.lock.each")
                 for text in check_lock_source(raw)]
              + [Issue(ERROR, "bad-value", text, filename, "runtime.state.lease") for text in check_lease_source(raw)]
              + [Issue(ERROR, "bad-lookup", text, filename, _spec_path(path)) for path, text in check_lookups(raw)]
              + [Issue(ERROR, "bad-fan-out", text, filename, ".".join(map(str, path)))
                 for path, text in work_problems(written)]
              + [Issue(ERROR, "driver-not-installed", text, filename, _spec_path(path))
                 for path, text in check_lookup_drivers(raw)]
              + [Issue(WARNING, "unbounded-listing", text, filename, _spec_path(path))
                 for path, text in check_lookup_warnings(raw)]
              + [Issue(ERROR, "bad-input", text, filename, ".".join(map(str, path))) for path, text in check_input(raw)]
              + [Issue(ERROR, "bad-label", text, filename, ".".join(map(str, path)))
                 for path, text in check_log_labels(raw)]
              + _macro_issues(raw, rules, base_dir, filename)
              + check_job(job, rules, filename))
    for issue in issues:
        issue.path, issue.message = told(issue.path, issue.message)
    if not strict:
        for issue in issues:
            if issue.severity == ERROR and issue.code in NON_STRICT_CODES:
                issue.severity = WARNING
    errors = [i for i in issues if i.severity == ERROR or (strict and i.severity == WARNING)]
    report = JobReport(not errors, issues, job)
    if report.valid:
        try:
            report.plan = build_plan(to_internal(job), rules.dependencies_of).describe()
        except PlanError as exc:
            report.issues.append(Issue(ERROR, "dependency", str(exc), filename))
            report.valid = False
    return report


def _from_mapping_or_path(job, overlays):
    if isinstance(job, Mapping):
        loaded = copy.deepcopy(dict(job))
        for overlay in overlays:
            loaded = merge_overlay(loaded, load_job(overlay, written=True))
        return loaded
    if isinstance(job, (str, os.PathLike)):
        return load_job(job, overlays=overlays, written=True)
    raise JobError("a job is a mapping or a path, not %s (YAML text: validate_job_text)" % type(job).__name__)


def validate_job(job, rules_for, overlays=(), config=None, strict=False, *, picks=True, base_dir=None):
    """
    Validates a job given as a mapping or a path (job.yaml or its folder) without secret values: as written (a
    top-level fan_out translated here, its findings told where the manifest has them).
    `rules_for(job)` returns the engine's JobRules; `config`: values for spec.config; `strict`: warnings and
    missing connectors fail too; `picks` False: `config` holds a fan-out pass's own values, which pick nothing;
    `base_dir`: the folder its `macros:` files start at (default: a path's).
    """
    filename = str(job) if isinstance(job, (str, os.PathLike)) else None
    if base_dir is None and filename is not None:
        base_dir = manifest_directory(filename)
    return _report(lambda: _from_mapping_or_path(job, list(overlays)), rules_for, config, strict, filename,
                   picks=picks, base_dir=base_dir)


def validate_job_text(text, rules_for, overlays=(), config=None, strict=False):
    """validate_job() for a job given as YAML text (overlays are still locations)."""
    return _report(lambda: load_job_text(text, overlays=list(overlays), written=True), rules_for, config, strict,
                   None)
