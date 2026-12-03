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

import yaml

__all__ = ["cannot_read", "invalid_yaml", "load_yaml", "load_yaml_text"]


class _ConfigLoader(yaml.SafeLoader):
    """SafeLoader that reads a bare `=` (YAML 1.1's "value" type, e.g. a filter operator) as text."""


_ConfigLoader.add_constructor("tag:yaml.org,2002:value", yaml.SafeLoader.construct_scalar)


def load_yaml(path):
    """Loads a YAML file; a bare `=` is read as text. Raises yaml.YAMLError."""
    with open(path, encoding="utf-8") as stream:
        return yaml.load(stream, Loader=_ConfigLoader)


def load_yaml_text(text):
    """load_yaml for YAML text. Raises yaml.YAMLError."""
    return yaml.load(text, Loader=_ConfigLoader)


def cannot_read(path, exc):
    """The message of a file that cannot be read (an OSError, or text that is not UTF-8)."""
    return "cannot read %r: %s" % (path, getattr(exc, "strerror", None) or str(exc) or type(exc).__name__)


def invalid_yaml(where, exc):
    """The message of text that is not YAML: `where` is not valid YAML at line L, column C: problem."""
    mark = getattr(exc, "problem_mark", None)
    position = " at line %d, column %d" % (mark.line + 1, mark.column + 1) if mark is not None else ""
    problem = getattr(exc, "problem", None)
    return "%s is not valid YAML%s%s" % (where, position, ": %s" % problem if problem else "")
