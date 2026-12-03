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

"""The bookkeeping store contract (runtime.state) shared by every engine and its errors."""

from collections.abc import Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

from streamwright.core.jobs.types import Lease, WriteReceipt

__all__ = ["STATUSES", "TERMINAL_STATUSES", "JobKeyTakenError", "LeaseHeldError", "StaleLeaseError", "StateError",
           "StateStore"]

# received -> processing -> committed -> acked -> completed; any other -> failed | abandoned;
# failed -> the status it failed from (retry) | abandoned; skipped: a run the lock policy pruned entirely
STATUSES = ("received", "processing", "committed", "acked", "completed", "failed", "abandoned", "skipped")
TERMINAL_STATUSES = ("completed", "abandoned", "skipped")


class StateError(Exception):
    """A bookkeeping operation that is not allowed (unknown status, impossible transition, bad sequence)."""


class MigrationsPendingError(StateError):
    """The state tables need migrations, and the run may not apply them (--apply-state-migrations, apply_migrations)."""


class StaleLeaseError(StateError):
    """The lease was taken over (or expired and was renewed by another worker): stop writing."""


class JobKeyTakenError(StateError):
    """A batch's job key is claimed by another batch (where it is unique): its work is done or under way."""

    def __init__(self, message, batch_id=None):
        super().__init__(message)
        self.batch_id = batch_id


class LeaseHeldError(StateError):
    """Another worker holds the job's lease or one of its requested tokens."""

    def __init__(self, message, conflicts=None):
        super().__init__(message)
        self.conflicts = dict(conflicts or {})


@runtime_checkable
class StateStore(Protocol):
    """
    Batches belong to a job and a scope (runtime.state.scope, "" for none): recovery, job keys, carried values,
    sequences and the outbox are per scope; leases are per token, so scopes and lock items exclude each other.
    """

    def initialize(self) -> None:
        """Creates or migrates the bookkeeping tables (ordered, idempotent migrations)."""

    def prepare(self, migrate: bool = True) -> None:
        """initialize() (`migrate`), or MigrationsPendingError when a migration is not applied."""

    def store_identity(self) -> str:
        """A stable identity of this state store, used to make per-run idempotency keys unique across stores."""

    def acquire_lease(self, job_name: str, owner_id: str, ttl_seconds: int, *, tokens: Sequence[str] = ("",),
                      optional: Sequence[str] = (), policy: str = "fail", timeout: float = 0.0) -> Lease:
        """Takes the needed `tokens` and the `optional` ones (prunable) under one epoch; see SqlStateStore."""
    def renew_owner(self, job_name: str, owner_id: str, ttl_seconds: int) -> set[str]:
        """Extends every row `owner_id` holds of the job (a run's heartbeat); the tokens it still holds."""
    def check_lease(self, lease: Lease) -> None:
        """Raises StaleLeaseError unless `lease` is still the current, unexpired lease."""
    def release_lease(self, lease: Lease) -> None: ...
    def release_owner(self, job_name: str, owner_id: str) -> None:
        """Deletes every row `owner_id` holds of the job."""
    def purge_leases(self, job_name: str, older_than: Any) -> int:
        """Deletes the rows that expired before `older_than`; how many."""
    def get_lease(self, job_name: str, token: str = "") -> dict[str, Any] | None: ...
    def list_leases(self, job_name: str) -> list[dict[str, Any]]: ...

    def next_batch_sequence(self, lease: Lease, scope: str = "") -> int:
        """One more than the highest sequence the job and scope ever used; purging batches never lowers it."""

    def record_batch(self, lease: Lease, batch_id: str, status: str, manifest: Mapping[str, Any], *,
                     batch_sequence: int | None = None, scope: str = "", job_key: str | None = None,
                     tokens: Mapping[str, Any] | None = None, error: str | None = None,
                     engine_metadata: Mapping[str, Any] | None = None, key_scope: str | None = None) -> None:
        """
        Creates a batch (needs batch_sequence; its job_key claimed where it is unique, `key_scope`: the scope by
        default, '' for the whole job; JobKeyTakenError when another batch has it) or moves it along the status
        machine; fenced by the lease.
        """

    def record_skipped(self, job_name: str, batch_id: str, manifest: Mapping[str, Any], *, scope: str = "",
                       tokens: Mapping[str, Any] | None = None) -> int:
        """Records a run the lock policy pruned entirely (status skipped); returns its sequence."""

    def record_receipt(self, lease: Lease, batch_id: str, receipt: WriteReceipt,
                       manifest: Mapping[str, Any] | None = None) -> None:
        """Stores an output's receipt (and the batch manifest, in the same transaction)."""

    def commit_batch(self, lease: Lease, batch_id: str, manifest: Mapping[str, Any],
                     events: Mapping[str, tuple[str, Sequence[Mapping[str, Any]]]],
                     schema_signatures: Sequence[tuple[str, str, str]] = ()) -> None:
        """
        Marks the batch committed and stores its outbox events ({output: (destination, rows)}) and the accepted
        schema signatures ([(path prefix, header hash, signature)]) atomically.
        """

    def retry_batch(self, lease: Lease, batch_id: str, *, resend: Sequence[str] | None = None) -> str:
        """
        Moves a failed batch back to the status it failed from, counting one more attempt; returns that status. In the
        same transaction its failed apply rows of the `resend` outputs (None: every output) go back to pending, except
        rows the operator skipped (UNKNOWN_OUTCOME); applied and in-flight rows are left as they are.
        """

    def forget_job_key(self, lease: Lease, job_key: str, scope: str = "") -> list[str]:
        """Releases `job_key` where it is unique (StateError while its batch is unfinished); the job ids it had."""

    def get_receipts(self, job_name: str, batch_id: str) -> dict[str, dict[str, Any]]: ...
    def get_batch(self, job_name: str, batch_id: str) -> dict[str, Any] | None: ...
    def find_batch_by_job_key(self, job_name: str, job_key: str, scope: str = "") -> dict[str, Any] | None: ...
    def find_latest_completed_batch(self, job_name: str, scope: str = "") -> dict[str, Any] | None: ...
    def list_incomplete_batches(self, job_name: str, scope: str = "", *,
                                lease: str | None = None) -> list[dict[str, Any]]: ...
    def list_batches(self, job_name: str, limit: int = 20, scope: str | None = None) -> list[dict[str, Any]]: ...
    def list_pending_events(self, job_name: str, scope: str = "") -> list[dict[str, Any]]: ...
    def list_events(self, job_name: str, batch_id: str, *, payloads: bool = False) -> list[dict[str, Any]]: ...
    def mark_events_sent(self, lease: Lease, batch_id: str, output_name: str,
                         event_sequences: Sequence[int]) -> None: ...
    def mark_events_in_flight(self, lease: Lease, batch_id: str, output_name: str,
                              event_sequences: Sequence[int]) -> None: ...
    def record_event_outcomes(self, lease: Lease, batch_id: str, output_name: str,
                              outcomes: Sequence[tuple[int, str, Any, str | None, str | None]]) -> None: ...
    def settle_in_flight_events(self, lease: Lease, batch_id: str, output_name: str | None, resend: bool) -> int: ...
    def purge_batches(self, job_name: str, older_than: Any, scope: str | None = None) -> int:
        """Deletes terminal batches last updated before `older_than` (an aware datetime)."""

    def get_schema_signatures(self, job_name: str) -> dict[str, str]: ...

    # the call-step cache (cache: {scope: store}; streamwright.core.jobs.state.cache)
    def cache_entry(self, job_name: str, key: str, stale_seconds: float = 0.0) -> dict[str, Any] | None: ...
    def cache_claim(self, job_name: str, key: str, *, step: str, label: str | None, owner: str,
                    claim_seconds: float) -> int | None: ...
    def cache_put_part(self, job_name: str, key: str, generation: int, part: int, *, blob: bytes, count: int,
                       claim_seconds: float) -> None: ...
    def cache_switch(self, job_name: str, key: str, epoch: int, *, ttl_seconds: float | None, records: int,
                     parts: int, stored_bytes: int) -> bool: ...
    def cache_release(self, job_name: str, key: str, epoch: int) -> None: ...
    def cache_part(self, job_name: str, key: str, generation: int, part: int) -> bytes | None: ...
    def cache_list(self, job_name: str | None = None) -> list[dict[str, Any]]: ...
    def cache_clear(self, job_name: str, step: str | None = None) -> int: ...
    def cache_purge(self, job_name: str, older_than: Any) -> int: ...

    # the run history (sw_runs; streamwright.core.jobs.state.runs)
    def mark_batch_resumed(self, lease: Lease, batch_id: str, run_id: str) -> None: ...
    def insight_batches(self, job_name: str, *, run_id: str | None = None, since: Any = None, until: Any = None,
                        status: str | None = None, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]: ...
    def insight_counts(self, job_name: str, *, run_id: str | None = None, since: Any = None,
                       until: Any = None) -> dict[str, Any]: ...
    def insight_receipts(self, job_name: str, *, run_id: str | None = None, since: Any = None,
                         until: Any = None) -> dict[str, dict[str, int]]: ...
    def insight_outbox(self, job_name: str, *, run_id: str | None = None, since: Any = None,
                       until: Any = None) -> dict[str, dict[str, int]]: ...
    def insight_rows(self, job_name: str, *, run_id: str | None = None, since: Any = None, until: Any = None,
                     statuses: Sequence[str] = ("failed", "in_flight", "pending"),
                     limit: int = 500) -> list[dict[str, Any]]: ...
    def insight_errors(self, job_name: str, *, run_id: str | None = None, since: Any = None, until: Any = None,
                       limit: int = 50) -> list[dict[str, Any]]: ...
    def insight_held(self, job_name: str, *, run_id: str | None = None, since: Any = None, until: Any = None,
                     limit: int = 5) -> list[str]: ...
    def record_run(self, job_name: str, run_id: str, outcome: Mapping[str, Any]) -> None: ...
    def list_runs(self, job_name: str | None = None, *, statuses: Sequence[str] = (), since: Any = None,
                  until: Any = None, text: str | None = None, sort: str = "started", descending: bool = True,
                  limit: int = 50, offset: int = 0, conditions: Sequence[Any] = ()) -> list[dict[str, Any]]: ...
    def count_runs(self, job_name: str | None = None, *, statuses: Sequence[str] = (), since: Any = None,
                   until: Any = None, text: str | None = None, conditions: Sequence[Any] = ()) -> int: ...
    def run_stats(self, job_name: str, *, since: Any = None, until: Any = None,
                  limit: int = 10000) -> dict[str, Any]: ...
    def get_run(self, job_name: str | None, run_id: str) -> dict[str, Any] | None: ...
    def latest_runs(self) -> list[dict[str, Any]]: ...
    def purge_runs(self, job_name: str, older_than: Any) -> int: ...
    def record_run_log(self, job_name: str, run_id: str, log: Mapping[str, Any]) -> None: ...
    def get_run_log(self, job_name: str | None, run_id: str) -> dict[str, Any] | None: ...
    def list_run_logs(self, run_ids: Sequence[str]) -> list[dict[str, Any]]: ...
