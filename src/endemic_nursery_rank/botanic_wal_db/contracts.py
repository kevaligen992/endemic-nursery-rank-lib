"""Data contracts and exceptions for the SQLite WAL nursery checkpoint ledger."""

from __future__ import annotations

from dataclasses import dataclass


class OptimisticLockConflictError(RuntimeError):
    """Raised when a write presents a stale policy_version under BEGIN IMMEDIATE."""


class IdempotencyConflictError(RuntimeError):
    """Raised when a reused commit_key carries a conflicting payload hash."""


@dataclass(frozen=True)
class EpochCheckpoint:
    """Persisted nursery ranking epoch snapshot stored in botanic_epochs."""

    epoch_id: int
    policy_version: int
    parent_epoch_id: int
    status: str
    weights_json: str
    grand_score_dec: str
    reduction_digest: str
    note: str
    created_ts: int


@dataclass(frozen=True)
class PlotCommitRecord:
    """Idempotent nursery batch commit record stored in plot_commits."""

    commit_key: str
    epoch_id: int
    policy_version: int
    shard_ids_csv: str
    plot_count: int
    score_dec: str
    payload_hash: str
    status: str
    created_ts: int


@dataclass(frozen=True)
class FrostHoldRecord:
    """Persisted shard quarantine or attenuation hold stored in frost_holds."""

    hold_id: str
    epoch_id: int
    policy_version: int
    shard_id: str
    severity: str
    reason: str
    active: bool


@dataclass(frozen=True)
class CommitOutcome:
    """Result returned after committing or idempotently replaying a nursery batch."""

    commit_key: str
    epoch_id: int
    policy_version: int
    idempotent_replay: bool
    status: str


@dataclass(frozen=True)
class RollbackOutcome:
    """Audit summary of rolling back the ledger to a historical epoch checkpoint."""

    rolled_back_from_epoch: int
    restored_epoch_id: int
    target_epoch_id: int
    new_policy_version: int
    invalidated_commit_keys: tuple[str, ...]
    released_hold_ids: tuple[str, ...]
    restored_weights_json: str
    rolled_back_recheck_keys: tuple[str, ...] = ()
    deactivated_restriction_rows: int = 0
    restored_restriction_rows: int = 0


class RecheckValidationError(ValueError):
    """Raised when a frost recheck references unknown or already-released plot records."""


@dataclass(frozen=True)
class PlotRestrictionRecord:
    """One immutable row of the per-plot frost restriction ledger (full audit trail)."""

    row_id: int
    plot_id: str
    shard_id: str
    severity: str
    source: str
    basis_hold_id: str
    reason: str
    epoch_id: int
    policy_version: int
    active: int
    superseded_by_row: int | None
    created_ts: int


@dataclass(frozen=True)
class FrostRecheckRecord:
    """Idempotent frost recheck receipt stored in frost_rechecks."""

    recheck_key: str
    epoch_id: int
    policy_version: int
    expected_policy_version: int
    payload_hash: str
    observed_count: int
    released_plot_ids: tuple[str, ...]
    retained_plot_ids: tuple[str, ...]
    restricted_plot_ids: tuple[str, ...]
    idempotent_replay: bool
    status: str
    created_ts: int


@dataclass(frozen=True)
class FrostRecheckOutcome:
    """Transactional result of applying or replaying one frost recheck."""

    recheck_key: str
    epoch_id: int
    policy_version: int
    expected_policy_version: int
    payload_hash: str
    observed_count: int
    released_plot_ids: tuple[str, ...]
    retained_plot_ids: tuple[str, ...]
    restricted_plot_ids: tuple[str, ...]
    idempotent_replay: bool
    status: str
    receipt: FrostRecheckRecord
