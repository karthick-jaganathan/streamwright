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

import pytest

from streamwright.core.runtime.logs.run_file import LOG_DIR_ENV
from streamwright.core.sdk.testing import FakeApi


@pytest.fixture(autouse=True)
def _no_shell_log_dir(monkeypatch):
    """A run writes a log file of its own only where its test says (--log-dir), never in the shell's log folder."""
    monkeypatch.delenv(LOG_DIR_ENV, raising=False)


@pytest.fixture
def api():
    """A local fake HTTP API (streamwright.core.sdk.testing.FakeApi)."""
    with FakeApi() as server:
        yield server

