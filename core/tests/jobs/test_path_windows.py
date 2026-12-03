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

"""Date windows and newest folders in read paths: rendering in a time zone, folder picks, the checks."""

import datetime
import re
import zoneinfo

from streamwright.core.jobs import naming
from streamwright.core.jobs.path_windows import expand_paths, window_problems
from streamwright.core.runtime.operations.files import READ_PATH

BATCH = "2026-11-28T20:15:00Z"                     # 2026-11-29 01:45 in Asia/Kolkata


def _paths(path, arguments, **options):
    return [window.path for window in expand_paths([path], arguments, batch_ts=BATCH, **options)]


def test_days_and_hours_count_back_from_the_batch_time_in_the_time_zone():
    assert _paths("c/{day:%Y%m%d}/*.csv", {"days": {"last": 2}}) == ["c/20261127/*.csv", "c/20261128/*.csv"]
    assert _paths("c/{day:%Y%m%d}/*.csv", {"days": {"last": 2}}, timezone="Asia/Kolkata") == [
        "c/20261128/*.csv", "c/20261129/*.csv"]
    assert _paths("c/{day:%Y%m%d}/*.csv", {"days": {"last": 1}, "timezone": "UTC"}, timezone="Asia/Kolkata") == [
        "c/20261128/*.csv"]                                             # the read's own timezone wins
    assert _paths("dt={hour:%Y-%m-%d}/hr={hour:%H}/*", {"hours": {"last": 2}}, timezone="Asia/Kolkata") == [
        "dt=2026-11-29/hr=00/*", "dt=2026-11-29/hr=01/*"]
    assert _paths("x/{today-1d:%Y/%m/%d}/*.json", {}) == ["x/2026/11/27/*.json"]
    assert _paths("x/{other}.csv", {}) == ["x/{other}.csv"]                       # not a placeholder: literal


def test_a_folder_name_a_glob_or_path_would_misread_is_never_picked():
    names = ["20261127", "~", "2026112[0-9]", "*", "..", "a?b", "50%"]
    assert _paths("c/{folder}/*.csv", {"folders": {"newest": 9}}, list_folders=lambda prefix: names) == [
        "c/20261127/*.csv", "c/~/*.csv"]


def test_newest_folders_are_listed_once_matched_and_kept_for_a_replay():
    listed, chosen = [], {}

    def folders(prefix):
        listed.append(prefix)
        return ["20261127", "tmp", "20250101", "20261129"]

    arguments = {"folders": {"newest": 2, "match": r"\d{8}"}}
    assert _paths("c/{folder}/*.csv", arguments, list_folders=folders, chosen=chosen) == [
        "c/20261127/*.csv", "c/20261129/*.csv"]
    assert chosen == {"c/": ["20261127", "20261129"]}
    assert _paths("c/{folder}/*.csv", arguments, list_folders=folders, chosen=chosen) == [
        "c/20261127/*.csv", "c/20261129/*.csv"] and listed == ["c/"]          # a replay reads the same folders


def test_placeholders_and_windows_go_together_and_are_checked():
    assert window_problems({"path": "a/{day}/*.csv"}) == ["{day} in `path` needs `days`"]
    assert window_problems({"path": "a/*.csv", "days": {"last": 2}}) == ["`days` needs {day} in `path`"]
    assert window_problems({"path": "a/{day}", "days": {"last": 0}}) == [
        "`days.last` is a whole number from 1 to 366"]
    assert "one window per read" in window_problems({"path": "a/{day}/{hour}", "days": {"last": 1},
                                                     "hours": {"last": 1}})[0]
    assert "fixed prefix" in window_problems({"path": "a*/{folder}/x", "folders": {"newest": 1}})[0]
    assert "unknown time zone 'Mars/Base'" in window_problems({"path": "a.csv", "timezone": "Mars/Base"})[0]
    assert "unsupported directive %Q" in window_problems({"path": "a/{day:%Q}", "days": {"last": 1}})[0]
    assert window_problems({"path": "a/{today:%Y%m%d}.csv"}) == []


def test_a_read_path_takes_percent_only_in_a_placeholder_and_is_checked_in_linear_time():
    assert re.match(READ_PATH, "c/{day:%Y%m%d}/{a,b}/x{.csv") and re.match(READ_PATH, "c/}/*.csv")
    assert not re.match(READ_PATH, "c/%Y/*.csv") and not re.match(READ_PATH, "c/{a?}/x")
    assert not re.match(READ_PATH, "{a}" * 60 + "%")       # exponential backtracking took about 2^60 steps here


def test_offsets_move_hours_in_elapsed_time_and_days_on_the_calendar_across_a_daylight_saving_change():
    spring = "2026-03-08T07:30:00Z"                        # 03:30 EDT, just after New York skipped 02:00-03:00
    paths = expand_paths(["h/{now-1h:%Y%m%d%H}/{now-2h:%H}/*.csv"], {}, batch_ts=spring,
                         timezone="America/New_York")
    assert [window.path for window in paths] == ["h/2026030801/00/*.csv"]
    after = datetime.datetime(2026, 3, 9, 0, 30, tzinfo=zoneinfo.ZoneInfo("America/New_York"))
    assert naming.shift(after, "-1d").strftime("%Y-%m-%d %H:%M") == "2026-03-08 00:30"     # not 03-07 23:30
