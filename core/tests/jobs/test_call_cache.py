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

"""A call step's cache: one fetch per key in a run (session) or across runs (store), parts, stale answers."""

import logging
import threading
import time
from types import MappingProxyType

import duckdb
import pytest

from streamwright.core.jobs import call_cache
from streamwright.core.jobs.call_cache import cache_key, cache_problems, cached_records, call_caches
from streamwright.core.jobs.state import open_sqlite, open_store
from streamwright.core.runtime.logs.context import bind

STEP = MappingProxyType({"name": "actions", "service": "GoogleAdsService", "method": "search",
                         "arguments": MappingProxyType({"customer_id": "1"})})
CONNECTION = MappingProxyType({"provider": "google_ads", "refresh_token": "tok-1", "login_customer_id": "9"})


def _calls(records, fail_at=None):
    made = []

    def produce():
        made.append(1)
        for number, record in enumerate(records):
            if number == fail_at:
                raise RuntimeError("the API is down")
            yield record
    return produce, made


def _read(step, produce, store=None, *, scope=None, connection=CONNECTION, job="job", config=None, secrets=None,
          sleep=time.sleep):
    return list(cached_records(step, scope, produce, job_name=job, connection=connection, config=config or {},
                               secrets=secrets or {}, store=store, sleep=sleep))


def test_the_key_takes_the_job_step_credentials_call_and_partition():
    keys = {cache_key("job", dict(STEP, cache={}), CONNECTION, None)[0],
            cache_key("job2", dict(STEP, cache={}), CONNECTION, None)[0],
            cache_key("job", dict(STEP, cache={}), dict(CONNECTION, refresh_token="tok-2"), None)[0],
            cache_key("job", dict(STEP, cache={}, arguments={"customer_id": "2"}), CONNECTION, None)[0],
            cache_key("job", dict(STEP, cache={}), CONNECTION, {"account": "a"})[0]}
    assert len(keys) == 5
    mine = dict(STEP, cache={"key": "mcc-9"})
    assert cache_key("job", mine, CONNECTION, None)[0] == cache_key(
        "job", dict(mine, arguments={"customer_id": "2"}), CONNECTION, None)[0]       # `key` replaces the call
    assert cache_key("job", mine, CONNECTION, {"p": 1})[1] == "mcc-9 p=1"


def test_the_call_and_key_render_with_the_config_so_different_accounts_never_share_an_answer(tmp_path):
    step = dict(STEP, cache={}, arguments={"customer_id": "{{ config.customer }}"})
    assert cache_key("job", step, CONNECTION, None, config={"customer": "1"})[0] != cache_key(
        "job", step, CONNECTION, None, config={"customer": "2"})[0]
    keyed = dict(STEP, cache={"key": "{{ config.manager_id }}"})
    first, label = cache_key("job", keyed, CONNECTION, {"p": 1}, config={"manager_id": "mcc-1"})
    assert label == "mcc-1 p=1" and first != cache_key("job", keyed, CONNECTION, {"p": 1},
                                                       config={"manager_id": "mcc-2"})[0]
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    cached = dict(step, cache={"scope": "store", "ttl": "1h"})
    connection = dict(CONNECTION, refresh_token="{{ secrets.token }}")
    produce, made = _calls([{"id": 1}])
    for customer, token in (("1", "tok-1"), ("2", "tok-1"), ("1", "tok-1"), ("1", "tok-2")):
        _read(cached, produce, store, connection=connection, config={"customer": customer}, secrets={"token": token})
    assert len(made) == 3                                   # customer 2 and a second token fetch for themselves
    assert all("tok-" not in entry["label"] for entry in store.cache_list("job"))


def test_a_session_cache_fetches_once_for_every_thread_and_pass_of_the_run():
    step = dict(STEP, cache={"scope": "session"})
    produce, made = _calls([{"id": n} for n in range(3)])
    slow = lambda: (time.sleep(0.05) or record for record in produce())         # noqa: E731
    found = []
    with call_caches():
        threads = [threading.Thread(target=bind(lambda: found.append(_read(step, slow)))) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert _read(step, produce) == [{"id": 0}, {"id": 1}, {"id": 2}]
    assert len(made) == 1 and found == [[{"id": 0}, {"id": 1}, {"id": 2}]] * 4
    assert _read(step, produce) == [{"id": 0}, {"id": 1}, {"id": 2}] and len(made) == 2      # no run: no cache


def test_a_session_answer_expires_after_its_ttl_and_a_failed_call_is_not_kept():
    step = dict(STEP, cache={"ttl": 0.05})
    produce, made = _calls([{"id": 1}])
    with call_caches():
        _read(step, produce)
        _read(step, produce)
        time.sleep(0.06)
        _read(step, produce)
        failing, tried = _calls([{"id": 1}, {"id": 2}], fail_at=1)
        other = dict(step, arguments={"customer_id": "x"})
        with pytest.raises(RuntimeError):
            _read(other, failing)
        with pytest.raises(RuntimeError):
            _read(other, failing)
    assert len(made) == 2 and len(tried) == 2


@pytest.fixture
def store(tmp_path):
    found = open_sqlite(str(tmp_path / "state.db"))
    found.initialize()
    return found


def test_a_store_cache_answers_later_runs_from_compressed_parts(store, monkeypatch):
    monkeypatch.setattr(call_cache, "PART_RECORDS", 2)
    step = dict(STEP, cache={"scope": "store", "ttl": "1h"})
    records = [{"id": n, "name": "n%d" % n} for n in range(5)]
    produce, made = _calls(records)
    assert _read(step, produce, store) == records
    entry = store.cache_list("job")[0]
    assert (entry["record_count"], entry["part_count"], entry["step"], entry["label"]) == (
        5, 3, "actions", "GoogleAdsService.search")
    assert _read(step, produce, store) == records and len(made) == 1                    # a later run: no call
    assert _read(step, produce, store, job="other") == records and len(made) == 2       # never across jobs


def test_runs_that_claim_a_new_duckdb_answer_at_once_fetch_it_once(tmp_path):
    con = duckdb.connect(str(tmp_path / "state.duckdb"))
    store = open_store(con.cursor, "duckdb", catalog="state")
    store.initialize()
    step = dict(STEP, cache={"scope": "store", "ttl": "1h"})
    produce, made = _calls([{"id": n} for n in range(3)])
    slow = lambda: (time.sleep(0.02) or record for record in produce())         # noqa: E731
    found, failed = [], []

    def run():
        try:
            found.append(_read(step, slow, store))
        except Exception as exc:
            failed.append(exc)

    threads = [threading.Thread(target=bind(run)) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    con.close()
    assert failed == [] and len(made) == 1 and found == [[{"id": 0}, {"id": 1}, {"id": 2}]] * 8


def test_a_stale_answer_stands_in_while_another_run_refreshes_or_when_the_call_fails_at_once(store):
    step = dict(STEP, cache={"scope": "store", "ttl": 0, "stale": "1h"})
    produce, made = _calls([{"id": 1}])
    assert _read(step, produce, store) == [{"id": 1}]                     # stored, and already expired (ttl 0)
    key = cache_key("job", step, CONNECTION, None)[0]
    assert store.cache_claim("job", key, step="actions", label=None, owner="other", claim_seconds=300) == 2
    assert _read(step, produce, store) == [{"id": 1}] and len(made) == 1  # another run refreshes: the stale one
    store.cache_release("job", key, 2)
    failing, tried = _calls([{"id": 2}], fail_at=0)
    assert _read(step, failing, store) == [{"id": 1}] and len(tried) == 1
    late, _ = _calls([{"id": 2}, {"id": 3}], fail_at=1)
    with pytest.raises(RuntimeError, match="the API is down"):             # after a record: it fails as uncached
        _read(step, late, store)
    assert store.cache_entry("job", key)["refreshing"] is False


def test_a_run_waits_for_another_runs_refresh_however_long_while_its_claim_holds(store):
    step = dict(STEP, cache={"scope": "store", "ttl": "1h"})
    key = cache_key("job", step, CONNECTION, None)[0]
    epoch = store.cache_claim("job", key, step="actions", label=None, owner="other", claim_seconds=300)
    waits = []

    def sleep(seconds):
        waits.append(seconds)
        if sum(waits) > 900:                                # the other run stores its answer 15 minutes in
            blob = call_cache.zlib.compress(b'{"id":7}')
            store.cache_put_part("job", key, epoch, 0, blob=blob, count=1, claim_seconds=300)
            store.cache_switch("job", key, epoch, ttl_seconds=3600, records=1, parts=1, stored_bytes=len(blob))

    produce, made = _calls([{"id": 1}])
    assert _read(step, produce, store, sleep=sleep) == [{"id": 7}]
    assert sum(waits) > 900 and not made


def test_each_cache_line_has_its_event_and_names_its_answer_by_its_key(store, caplog):
    caplog.set_level(logging.INFO, logger="streamwright.cache")
    produce, _ = _calls([{"id": 1}])
    with call_caches():
        _read(dict(STEP, cache={}), produce)
        _read(dict(STEP, cache={}), produce)
    step = dict(STEP, cache={"scope": "store", "ttl": 0, "stale": "1h"})
    key = cache_key("job", step, CONNECTION, None)[0]
    _read(step, produce, store)                                             # stored, and already expired
    store.cache_claim("job", key, step="actions", label=None, owner="other", claim_seconds=300)
    _read(step, produce, store)                                             # another run refreshes it
    store.cache_release("job", key, 2)
    _read(step, _calls([{"id": 2}], fail_at=0)[0], store)                   # the call fails at once
    lines = caplog.records
    assert [(line.event, line.cache_scope) for line in lines] == [
        ("cache_miss", "session"), ("cache_stored", "session"), ("cache_hit", "session"), ("cache_miss", "store"),
        ("cache_stored", "store"), ("cache_stale", "store"), ("cache_miss", "store"), ("cache_fallback", "store")]
    assert {line.cache_key for line in lines[3:]} == {key[:12]} and lines[-1].levelname == "WARNING"
    assert lines[2].records == 1 and lines[2].age_s == 0 and lines[-1].age_s >= 0
    assert lines[5].getMessage().endswith("1 stale cached record(s), 0 s old, while another run refreshes them "
                                          "(GoogleAdsService.search, key %s)" % key[:12])


@pytest.mark.parametrize(("step", "problem"), [
    (dict(STEP, cache={"scope": "store"}), "needs a ttl"),
    (dict(STEP, cache={"stale": "5m"}), "only with scope: store"),
    (dict(STEP, cache={"ttl": "soon"}), "is not a duration"),
    ({"name": "r", "async_job": {}, "cache": {}}, "not on an async_job step"),
    ({"name": "r", "request": {"path": "/x", "method": "PUT"}, "cache": {}}, "not on a PUT request"),
])
def test_validate_refuses_a_cache_on_what_cannot_be_replayed(step, problem):
    found = cache_problems(step, {"provider": "restapi"})
    assert any(problem in message for _, message, _ in found), found
    assert cache_problems(dict(STEP, cache={"scope": "store", "ttl": "6h", "stale": "30m"}), CONNECTION) == []
