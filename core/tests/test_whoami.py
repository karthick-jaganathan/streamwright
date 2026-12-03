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

"""whoami: the person who logged in, after sudo or su switched users (`alice (as release)@host`)."""

import socket
from types import MappingProxyType, SimpleNamespace

import pytest

from streamwright.core.runtime import whoami

_NAMES = MappingProxyType({0: "root", 1001: "alice", 1002: "release", 1003: "bob"})


@pytest.fixture
def proc(tmp_path, monkeypatch):
    """A /proc of `sudo su - release` from alice's SSH login: python (release) < bash (release) < su < sudo < bash
    (alice) < sshd < systemd."""
    monkeypatch.setattr(whoami, "pwd", SimpleNamespace(getpwuid=lambda uid: SimpleNamespace(pw_name=_NAMES[uid])))
    for pid, parent, uid in ((900, 800, 1002), (800, 700, 1002), (700, 600, 0), (600, 500, 0), (500, 400, 1001),
                             (400, 1, 0), (1, 0, 0)):
        (tmp_path / str(pid)).mkdir()
        (tmp_path / str(pid) / "status").write_text("Name:\tx\nPPid:\t%d\nUid:\t%d\t%d\t0\t0\n" % (parent, uid, uid))
    (tmp_path / "self").mkdir()
    (tmp_path / "self" / "loginuid").write_text("4294967295")      # no login uid: the login set none
    return tmp_path


def test_sudo_su_dash_names_who_logged_in(proc, monkeypatch):
    monkeypatch.setattr(whoami.getpass, "getuser", lambda: "release")
    assert whoami.whoami(proc=proc, pid=900, environ={}) == "alice (as release)@%s" % socket.gethostname()
    (proc / "self" / "loginuid").write_text("1003")                 # the kernel's login uid comes first
    assert whoami.login_name("release", proc=proc, pid=900, environ={}) == "bob"
    (proc / "self" / "loginuid").write_text("1002")                 # it names release: the parents are asked next
    assert whoami.login_name("release", proc=proc, pid=900, environ={}) == "alice"


def test_hidden_parents_fall_back_to_sudo_user(proc):
    (proc / "700" / "status").unlink()                              # hidepid: root's processes are not shown
    assert whoami.login_name("release", proc=proc, pid=900, environ={}) is None
    assert whoami.login_name("release", proc=proc, pid=900, environ={"SUDO_USER": "alice"}) == "alice"
    assert whoami.login_name("alice", proc=proc, pid=500, environ={"SUDO_USER": "alice"}) is None
