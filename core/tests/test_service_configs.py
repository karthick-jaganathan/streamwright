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

"""The files of the long-running commands as tools see them (serve.yaml here; a plug-in adds its own, console.yaml)."""

import logging
import re
from types import SimpleNamespace

import pytest
import yaml

from streamwright.core import service_configs as configs
from streamwright.core.runtime import plugins
from streamwright.core.service_configs import SERVE
from streamwright.core.validation.engine import is_valid, validate_file


@pytest.fixture
def installed(monkeypatch):
    """The service configs of the plug-ins given (none by default), as if they were installed."""
    def install(*entries):
        monkeypatch.setattr(plugins, "entry_point_source", lambda: {plugins.SERVICE_CONFIGS: list(entries)})
        configs.service_configs.cache_clear()
    install()
    yield install
    configs.service_configs.cache_clear()


def test_the_guide_example_fits_its_schema_and_its_checks():
    jsonschema = pytest.importorskip("jsonschema")
    example = re.search(r"```yaml\n(.*?)```", SERVE.guide(), re.S).group(1)
    jsonschema.Draft7Validator(SERVE.json_schema()).validate(yaml.safe_load(example))
    issues = SERVE.validate(text=example)
    assert issues and {issue.code for issue in issues} == {"files-not-read"}
    assert is_valid(issues, strict=True)


def test_a_text_says_what_it_names_but_cannot_read():
    text = yaml.safe_dump({"kind": "serve", "include": ["more/*.yaml"],
                           "jobs": {"export": {"manifest": "jobs/export.yaml"}}})
    issues = SERVE.validate(text=text)
    assert [(issue.code, issue.message.split(":")[0]) for issue in issues] == [("files-not-read", "include"),
                                                                              ("files-not-read", "jobs")]
    assert "more/*.yaml" in issues[0].message and "export" in issues[1].message


def test_every_definition_and_top_level_key_says_what_it_is():
    built = SERVE.json_schema()
    assert [name for name, part in [*built["definitions"].items(), *built["properties"].items()]
            if not part.get("description")] == []


def test_its_kind_says_what_a_file_is(tmp_path, installed):
    path = tmp_path / "serve.yaml"
    path.write_text("kind: serve\ncors: {origins: ['https://ui.example.com']}\njobs: {}\n")
    assert [(issue.code, issue.message) for issue in validate_file(str(path))] == [
        ("serve-config", "jobs: needs at least 1 entry")]
    path.write_text("jobs:\n  export: {manifest: export.yaml}\n")               # no kind: no guessing
    missing = next(issue.message for issue in validate_file(str(path)) if issue.code == "missing-key")
    assert "missing `kind: source`" in missing and "serve" in missing
    assert [issue.message for issue in SERVE.validate(str(path))] == ["kind: `kind` is required (`kind: serve`)"]


def test_a_plug_in_adds_its_file_and_a_console_yaml_without_it_says_what_to_install(tmp_path, installed, caplog):
    path = tmp_path / "console.yaml"
    path.write_text("kind: console\nclients: {}\n")
    assert [issue.message for issue in validate_file(str(path))] == [
        "kind 'console' is checked by streamwright-console, which is not installed: pip install streamwright-console"]
    console = configs.ServiceConfig(name="console", file="console.yaml", title="t", code="console-config",
                                    field=SERVE.field, included=SERVE.included, check=lambda path, text: ([], []),
                                    check_text=lambda text: ([], []), package="streamwright.core.serve")
    broken = SimpleNamespace(name="broken", load=lambda: 1 / 0)
    installed(SimpleNamespace(name="console", load=lambda: console), broken)
    with caplog.at_level(logging.WARNING):
        assert configs.service_kinds() == ("serve", "console")
    assert "service config plug-in broken cannot be loaded: ZeroDivisionError" in caplog.text
    assert configs.service_config_of({"kind": "console"}) is console


def test_a_folder_is_its_file_and_yaml_errors_have_a_line(tmp_path):
    assert [(issue.code, issue.message) for issue in SERVE.validate(str(tmp_path))] == [
        ("unreadable-file", "directory %r has no serve.yaml or serve.yml" % str(tmp_path))]
    broken = "jobs:\n  a: {manifest: [}\n"
    (tmp_path / "serve.yaml").write_text(broken)
    for issues in (SERVE.validate(str(tmp_path)), SERVE.validate(text=broken)):
        assert [(issue.code, issue.line) for issue in issues] == [("yaml-syntax", 2)]
