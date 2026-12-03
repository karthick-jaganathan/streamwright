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
Who runs this process, for a record that names a person (an acknowledgement's acked_by): `user@host`, and when sudo or
su switched users since the login, the person who logged in too: `alice (as release)@host`.

The person who logged in is the first of these that names another user than the one running:
- the login uid the kernel keeps (/proc/self/loginuid): PAM sets it at login (sshd, login, cron), and sudo and su keep
  it;
- the outermost user other than root among the process's parents (/proc): after `sudo su - release`, alice's shell is
  still above (a login that sets no login uid);
- SUDO_USER: what sudo sets (`su -` and `sudo -i` start a login shell, and `su -` clears it).
"""

import getpass
import os
import socket
from pathlib import Path

try:
    import pwd
except ImportError:                               # Windows: no password database
    pwd = None

__all__ = ["login_name", "whoami"]

PROC = Path("/proc")
_NO_LOGIN_UID = 4294967295                        # (uid_t) -1: no login uid set
_MOST_PARENTS = 64


def _user_name(uid):
    try:
        return pwd.getpwuid(uid).pw_name if pwd is not None and uid is not None else None
    except KeyError:                              # a uid the password database lacks (a container's)
        return None


def _login_uid(proc):
    try:
        uid = int((proc / "self" / "loginuid").read_text().strip())
    except (OSError, ValueError):                 # not Linux, or a kernel without audit
        return None
    return None if uid == _NO_LOGIN_UID else uid


def _parent_and_uid(proc, pid):
    """(parent pid, real uid) of a process; None when it is gone or hidden (/proc mounted with hidepid)."""
    try:
        lines = (proc / str(pid) / "status").read_text().splitlines()
    except OSError:
        return None
    found = {line.split(":", 1)[0]: line.split()[1:] for line in lines if line.startswith(("PPid:", "Uid:"))}
    try:
        return int(found["PPid"][0]), int(found["Uid"][0])
    except (KeyError, IndexError, ValueError):
        return None


def _outermost_uid(proc, pid):
    """The uid of the outermost process other than root's from `pid` up through its parents, or None."""
    outermost, seen = None, set()
    while pid > 0 and pid not in seen and len(seen) < _MOST_PARENTS:
        seen.add(pid)
        found = _parent_and_uid(proc, pid)
        if found is None:
            break
        pid, uid = found
        if uid != 0:
            outermost = uid
    return outermost


def login_name(user, *, proc=None, pid=None, environ=None):
    """The person who logged in, when another user than `user` (sudo or su switched since); else None."""
    proc, environ = PROC if proc is None else proc, os.environ if environ is None else environ
    candidates = (lambda: _user_name(_login_uid(proc)),
                  lambda: _user_name(_outermost_uid(proc, os.getpid() if pid is None else pid)),
                  lambda: environ.get("SUDO_USER"))
    for candidate in candidates:
        name = candidate()
        if name and name != user:
            return name
    return None


def whoami(*, proc=None, pid=None, environ=None):
    """`user@host`; `alice (as release)@host` when alice logged in and sudo or su made her release since."""
    try:
        user = getpass.getuser()
    except (OSError, KeyError):                   # no user name in the environment, nor in the password database
        user = "unknown"
    login = login_name(user, proc=proc, pid=pid, environ=environ)
    return "%s@%s" % ("%s (as %s)" % (login, user) if login else user, socket.gethostname())
