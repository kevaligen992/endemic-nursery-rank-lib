"""SQLite WAL ledger implementing optimistic concurrency, dedupe, retraction, and rollback."""

from __future__ import annotations

import sqlite3
import time
from typing import Sequence

from endemic_nursery_rank.frost_risk_guard.contracts import ShardRiskAssessment
from endemic_nursery_rank.site_score_accum.contracts import FeatureWeights

from .contracts import (
    CommitOutcome,
    EpochCheckpoint,
    FrostHoldRecord,
    FrostRecheckOutcome,
    FrostRecheckRecord,
    IdempotencyConflictError,
    OptimisticLockConflictError,
    PlotCommitRecord,
    PlotRestrictionRecord,
    RecheckValidationError,
    RollbackOutcome,
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS botanic_epochs (
    epoch_id INTEGER PRIMARY KEY AUTOINCREMENT,
    policy_version INTEGER NOT NULL UNIQUE,
    parent_epoch_id INTEGER NOT NULL,
    status TEXT NOT NULL,
    weights_json TEXT NOT NULL,
    grand_score_dec TEXT NOT NULL,
    reduction_digest TEXT NOT NULL,
    note TEXT NOT NULL,
    created_ts INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS plot_commits (
    commit_key TEXT PRIMARY KEY,
    epoch_id INTEGER NOT NULL,
    policy_version INTEGER NOT NULL,
    shard_ids_csv TEXT NOT NULL,
    plot_count INTEGER NOT NULL,
    score_dec TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    created_ts INTEGER NOT NULL,
    FOREIGN KEY (epoch_id) REFERENCES botanic_epochs(epoch_id)
);
CREATE TABLE IF NOT EXISTS frost_holds (
    hold_id TEXT PRIMARY KEY,
    epoch_id INTEGER NOT NULL,
    policy_version INTEGER NOT NULL,
    shard_id TEXT NOT NULL,
    severity TEXT NOT NULL,
    reason TEXT NOT NULL,
    active INTEGER NOT NULL,
    FOREIGN KEY (epoch_id) REFERENCES botanic_epochs(epoch_id)
);
CREATE TABLE IF NOT EXISTS plot_restrictions (
    row_id INTEGER PRIMARY KEY AUTOINCREMENT,
    plot_id TEXT NOT NULL,
    shard_id TEXT NOT NULL,
    severity TEXT NOT NULL,
    source TEXT NOT NULL,
    basis_hold_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    epoch_id INTEGER NOT NULL,
    policy_version INTEGER NOT NULL,
    active INTEGER NOT NULL,
    superseded_by_row INTEGER,
    created_ts INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_plot_restrictions_active
    ON plot_restrictions(active, plot_id);
CREATE INDEX IF NOT EXISTS idx_plot_restrictions_epoch
    ON plot_restrictions(epoch_id);
CREATE TABLE IF NOT EXISTS frost_rechecks (
    recheck_key TEXT PRIMARY KEY,
    epoch_id INTEGER NOT NULL,
    policy_version INTEGER NOT NULL,
    expected_policy_version INTEGER NOT NULL,
    payload_hash TEXT NOT NULL,
    observed_count INTEGER NOT NULL,
    released_plot_ids_csv TEXT NOT NULL,
    retained_plot_ids_csv TEXT NOT NULL,
    restricted_plot_ids_csv TEXT NOT NULL,
    status TEXT NOT NULL,
    created_ts INTEGER NOT NULL,
    FOREIGN KEY (epoch_id) REFERENCES botanic_epochs(epoch_id)
);
"""


class BotanicWalDbService:
    """Transactional SQLite WAL store for botanic_epochs, plot_commits, and frost_holds."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._conn = sqlite3.connect(
            db_path, timeout=5.0, isolation_level=None, check_same_thread=False
        )
        self._conn.row_factory = sqlite3.Row
        if self._db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._conn.execute("PRAGMA busy_timeout=5000;")
        self._conn.executescript(SCHEMA_SQL)
        self._ensure_genesis_epoch()

    def _ensure_genesis_epoch(self) -> None:
        row = self._conn.execute("SELECT COUNT(*) AS cnt FROM botanic_epochs").fetchone()
        if row and int(row["cnt"]) > 0:
            return
        genesis = FeatureWeights(0.30, 0.25, 0.20, 0.25, policy_version=1, step_index=0)
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                "INSERT INTO botanic_epochs (policy_version, parent_epoch_id, status, weights_json, "
                "grand_score_dec, reduction_digest, note, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (1, 0, "active", genesis.to_json(), "0.000000000000000000", "genesis", "initial_nursery_baseline", int(time.time())),
            )
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def close(self) -> None:
        self._conn.close()

    @staticmethod
    def _row_to_epoch(row: sqlite3.Row) -> EpochCheckpoint:
        return EpochCheckpoint(
            epoch_id=int(row["epoch_id"]),
            policy_version=int(row["policy_version"]),
            parent_epoch_id=int(row["parent_epoch_id"]),
            status=str(row["status"]),
            weights_json=str(row["weights_json"]),
            grand_score_dec=str(row["grand_score_dec"]),
            reduction_digest=str(row["reduction_digest"]),
            note=str(row["note"]),
            created_ts=int(row["created_ts"]),
        )

    def _next_policy_version(self) -> int:
        row = self._conn.execute("SELECT MAX(policy_version) AS max_ver FROM botanic_epochs").fetchone()
        return int(row["max_ver"]) + 1

    def get_active_epoch(self) -> EpochCheckpoint:
        row = self._conn.execute(
            "SELECT * FROM botanic_epochs WHERE status = 'active' ORDER BY epoch_id DESC LIMIT 1"
        ).fetchone()
        if row is None:
            raise RuntimeError("No active epoch found in botanic_epochs")
        return self._row_to_epoch(row)

    def list_epochs(self) -> tuple[EpochCheckpoint, ...]:
        rows = self._conn.execute("SELECT * FROM botanic_epochs ORDER BY epoch_id ASC").fetchall()
        return tuple(self._row_to_epoch(row) for row in rows)

    def list_commits(self, include_inactive: bool = True) -> tuple[PlotCommitRecord, ...]:
        where = "" if include_inactive else "WHERE status = 'committed' "
        rows = self._conn.execute(
            f"SELECT * FROM plot_commits {where}ORDER BY epoch_id ASC, commit_key ASC"
        ).fetchall()
        return tuple(
            PlotCommitRecord(
                str(r["commit_key"]), int(r["epoch_id"]), int(r["policy_version"]),
                str(r["shard_ids_csv"]), int(r["plot_count"]), str(r["score_dec"]),
                str(r["payload_hash"]), str(r["status"]), int(r["created_ts"]),
            )
            for r in rows
        )

    def list_active_holds(self) -> tuple[FrostHoldRecord, ...]:
        rows = self._conn.execute(
            "SELECT * FROM frost_holds WHERE active = 1 ORDER BY epoch_id ASC, hold_id ASC"
        ).fetchall()
        return tuple(
            FrostHoldRecord(
                str(r["hold_id"]), int(r["epoch_id"]), int(r["policy_version"]),
                str(r["shard_id"]), str(r["severity"]), str(r["reason"]), bool(r["active"]),
            )
            for r in rows
        )

    def commit_batch(
        self,
        commit_key: str,
        expected_policy_version: int,
        payload_hash: str,
        shard_ids: Sequence[str],
        plot_count: int,
        grand_score_dec: str,
        reduction_digest: str,
        weights_json: str,
        assessments: Sequence[ShardRiskAssessment] = (),
        note: str = "micro_batch_commit",
        restricted_plots: Sequence[tuple[str, str, str]] = (),
    ) -> CommitOutcome:
        """Atomically persist an idempotent batch commit under BEGIN IMMEDIATE locking."""
        now_ts = int(time.time())
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self._conn.execute(
                "SELECT * FROM plot_commits WHERE commit_key = ?", (commit_key,)
            ).fetchone()
            if existing is not None:
                if str(existing["payload_hash"]) != payload_hash:
                    raise IdempotencyConflictError(
                        f"commit_key={commit_key} already committed with different payload_hash"
                    )
                self._conn.execute("COMMIT")
                return CommitOutcome(
                    commit_key, int(existing["epoch_id"]), int(existing["policy_version"]),
                    True, str(existing["status"]),
                )

            active_row = self._conn.execute(
                "SELECT * FROM botanic_epochs WHERE status = 'active' ORDER BY epoch_id DESC LIMIT 1"
            ).fetchone()
            if active_row is None:
                raise RuntimeError("Missing active epoch during commit")
            current_ver = int(active_row["policy_version"])
            if expected_policy_version != current_ver:
                raise OptimisticLockConflictError(
                    f"Optimistic lock failed: expected={expected_policy_version}, active={current_ver}"
                )

            next_ver = self._next_policy_version()
            cur = self._conn.execute(
                "INSERT INTO botanic_epochs (policy_version, parent_epoch_id, status, weights_json, "
                "grand_score_dec, reduction_digest, note, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (next_ver, int(active_row["epoch_id"]), "active", weights_json, grand_score_dec, reduction_digest, note, now_ts),
            )
            new_epoch_id = int(cur.lastrowid)
            self._conn.execute(
                "INSERT INTO plot_commits (commit_key, epoch_id, policy_version, shard_ids_csv, "
                "plot_count, score_dec, payload_hash, status, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (commit_key, new_epoch_id, next_ver, ",".join(sorted(set(shard_ids))), int(plot_count), grand_score_dec, payload_hash, "committed", now_ts),
            )
            for item in assessments:
                if item.status in ("quarantined", "attenuated"):
                    self._conn.execute(
                        "INSERT INTO frost_holds (hold_id, epoch_id, policy_version, shard_id, severity, reason, active) "
                        "VALUES (?, ?, ?, ?, ?, ?, 1)",
                        (f"hold_{new_epoch_id}_{item.shard_id}", new_epoch_id, next_ver, item.shard_id, item.status, item.reason),
                    )
            hold_reason_by_shard = {
                item.shard_id: item.reason
                for item in assessments
                if item.status in ("quarantined", "attenuated")
            }
            seeded_pairs: set[tuple[str, str]] = set()
            for plot_id, shard_id, severity in restricted_plots:
                pair = (plot_id, shard_id)
                if pair in seeded_pairs:
                    continue
                seeded_pairs.add(pair)
                prior = self._conn.execute(
                    "SELECT row_id FROM plot_restrictions WHERE plot_id = ? AND active = 1",
                    (plot_id,),
                ).fetchone()
                cur_seed = self._conn.execute(
                    "INSERT INTO plot_restrictions (plot_id, shard_id, severity, source, basis_hold_id, "
                    "reason, epoch_id, policy_version, active, superseded_by_row, created_ts) "
                    "VALUES (?, ?, ?, 'hold_seed', ?, ?, ?, ?, 1, NULL, ?)",
                    (
                        plot_id, shard_id, severity,
                        f"hold_{new_epoch_id}_{shard_id}",
                        hold_reason_by_shard.get(shard_id, "frost_shard_hold"),
                        new_epoch_id, next_ver, now_ts,
                    ),
                )
                # A plot carries at most one active restriction: link the prior
                # active row to the freshest hold row for precise rollback restore.
                if prior is not None:
                    self._conn.execute(
                        "UPDATE plot_restrictions SET active = 0, superseded_by_row = ? "
                        "WHERE row_id = ?",
                        (int(cur_seed.lastrowid), int(prior["row_id"])),
                    )
            self._conn.execute("COMMIT")
            return CommitOutcome(commit_key, new_epoch_id, next_ver, False, "committed")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def retract_commit(
        self,
        commit_key: str,
        expected_policy_version: int,
        reconciled_score_dec: str,
        reconciled_digest: str,
        reconciled_weights_json: str,
    ) -> CommitOutcome:
        """Retract a late/invalid commit and record a reconciled epoch checkpoint."""
        now_ts = int(time.time())
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            active_row = self._conn.execute(
                "SELECT * FROM botanic_epochs WHERE status = 'active' ORDER BY epoch_id DESC LIMIT 1"
            ).fetchone()
            if active_row is None:
                raise RuntimeError("No active epoch found")
            current_ver = int(active_row["policy_version"])
            if expected_policy_version != current_ver:
                raise OptimisticLockConflictError(
                    f"Retraction lock failed: expected={expected_policy_version}, active={current_ver}"
                )
            commit_row = self._conn.execute(
                "SELECT * FROM plot_commits WHERE commit_key = ?", (commit_key,)
            ).fetchone()
            if commit_row is None:
                raise KeyError(f"Unknown commit_key={commit_key}")
            if str(commit_row["status"]) == "retracted":
                self._conn.execute("COMMIT")
                return CommitOutcome(commit_key, int(active_row["epoch_id"]), current_ver, True, "retracted")

            next_ver = self._next_policy_version()
            self._conn.execute("UPDATE plot_commits SET status = 'retracted' WHERE commit_key = ?", (commit_key,))
            cur = self._conn.execute(
                "INSERT INTO botanic_epochs (policy_version, parent_epoch_id, status, weights_json, "
                "grand_score_dec, reduction_digest, note, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (next_ver, int(active_row["epoch_id"]), "active", reconciled_weights_json, reconciled_score_dec, reconciled_digest, f"retracted:{commit_key}", now_ts),
            )
            self._conn.execute("COMMIT")
            return CommitOutcome(commit_key, int(cur.lastrowid), next_ver, False, "retracted")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def rollback_to_epoch(self, target_epoch_id: int, reason: str = "operator_rollback") -> RollbackOutcome:
        """Roll back later epochs/commits/holds and advance policy_version to fence stale writers."""
        now_ts = int(time.time())
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            target = self._conn.execute(
                "SELECT * FROM botanic_epochs WHERE epoch_id = ?", (target_epoch_id,)
            ).fetchone()
            if target is None:
                raise KeyError(f"Unknown target_epoch_id={target_epoch_id}")
            active_row = self._conn.execute(
                "SELECT * FROM botanic_epochs WHERE status = 'active' ORDER BY epoch_id DESC LIMIT 1"
            ).fetchone()
            if active_row is None:
                raise RuntimeError("Missing active epoch")

            inv_commits = [
                str(r["commit_key"])
                for r in self._conn.execute(
                    "SELECT commit_key FROM plot_commits WHERE epoch_id > ? AND status = 'committed'",
                    (target_epoch_id,),
                ).fetchall()
            ]
            rel_holds = [
                str(r["hold_id"])
                for r in self._conn.execute(
                    "SELECT hold_id FROM frost_holds WHERE epoch_id > ? AND active = 1",
                    (target_epoch_id,),
                ).fetchall()
            ]
            rolled_back_rechecks = [
                str(r["recheck_key"])
                for r in self._conn.execute(
                    "SELECT recheck_key FROM frost_rechecks WHERE epoch_id > ? AND status = 'committed'",
                    (target_epoch_id,),
                ).fetchall()
            ]

            self._conn.execute(
                "UPDATE botanic_epochs SET status = 'rolled_back' WHERE epoch_id > ? AND status = 'active'",
                (target_epoch_id,),
            )
            self._conn.execute(
                "UPDATE plot_commits SET status = 'rolled_back' WHERE epoch_id > ? AND status = 'committed'",
                (target_epoch_id,),
            )
            self._conn.execute(
                "UPDATE frost_holds SET active = 0 WHERE epoch_id > ? AND active = 1",
                (target_epoch_id,),
            )
            self._conn.execute(
                "UPDATE frost_rechecks SET status = 'rolled_back' WHERE epoch_id > ? AND status = 'committed'",
                (target_epoch_id,),
            )
            deactivated_cur = self._conn.execute(
                "UPDATE plot_restrictions SET active = 0, superseded_by_row = NULL "
                "WHERE epoch_id > ? AND active = 1 AND source <> 'recheck_release'",
                (target_epoch_id,),
            )
            deactivated_rows = int(deactivated_cur.rowcount or 0)
            # Undo supersession chains created after the target checkpoint:
            # reactivate the exact predecessor rows of post-target hold seeds and
            # recheck releases. Changes at or before the target stay in effect.
            restored_cur = self._conn.execute(
                "UPDATE plot_restrictions SET active = 1, superseded_by_row = NULL "
                "WHERE row_id IN ("
                "  SELECT pr.row_id FROM plot_restrictions pr "
                "  JOIN plot_restrictions successor ON pr.superseded_by_row = successor.row_id "
                "  WHERE successor.epoch_id > ?"
                ") AND active = 0",
                (target_epoch_id,),
            )
            restored_rows = int(restored_cur.rowcount or 0)

            next_ver = self._next_policy_version()
            restored = FeatureWeights.from_json(str(target["weights_json"]))
            bumped = FeatureWeights(
                restored.soil_ph_w, restored.chill_hours_w, restored.canopy_ratio_w,
                restored.drainage_idx_w, policy_version=next_ver, step_index=restored.step_index,
            )
            cur = self._conn.execute(
                "INSERT INTO botanic_epochs (policy_version, parent_epoch_id, status, weights_json, "
                "grand_score_dec, reduction_digest, note, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (next_ver, target_epoch_id, "active", bumped.to_json(), str(target["grand_score_dec"]), str(target["reduction_digest"]), f"rollback_to_{target_epoch_id}:{reason}", now_ts),
            )
            self._conn.execute("COMMIT")
            return RollbackOutcome(
                int(active_row["epoch_id"]), int(cur.lastrowid), target_epoch_id, next_ver,
                tuple(sorted(inv_commits)), tuple(sorted(rel_holds)), bumped.to_json(),
                rolled_back_recheck_keys=tuple(sorted(rolled_back_rechecks)),
                deactivated_restriction_rows=deactivated_rows,
                restored_restriction_rows=restored_rows,
            )
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    @staticmethod
    def _row_to_restriction(row: sqlite3.Row) -> PlotRestrictionRecord:
        sup_val = row["superseded_by_row"]
        return PlotRestrictionRecord(
            row_id=int(row["row_id"]),
            plot_id=str(row["plot_id"]),
            shard_id=str(row["shard_id"]),
            severity=str(row["severity"]),
            source=str(row["source"]),
            basis_hold_id=str(row["basis_hold_id"]),
            reason=str(row["reason"]),
            epoch_id=int(row["epoch_id"]),
            policy_version=int(row["policy_version"]),
            active=int(row["active"]),
            superseded_by_row=None if sup_val is None else int(sup_val),
            created_ts=int(row["created_ts"]),
        )

    def list_restricted_plots(self, include_inactive: bool = False) -> tuple[PlotRestrictionRecord, ...]:
        """Read the current per-plot restriction ledger (active rows by default)."""
        where = "" if include_inactive else "WHERE active = 1 "
        rows = self._conn.execute(
            f"SELECT * FROM plot_restrictions {where}ORDER BY plot_id ASC, row_id ASC"
        ).fetchall()
        return tuple(self._row_to_restriction(row) for row in rows)

    def list_frost_rechecks(self, include_inactive: bool = True) -> tuple[FrostRecheckRecord, ...]:
        """Read idempotent recheck receipts, newest ledger order last."""
        where = "" if include_inactive else "WHERE status = 'committed' "
        rows = self._conn.execute(
            f"SELECT * FROM frost_rechecks {where}ORDER BY epoch_id ASC, recheck_key ASC"
        ).fetchall()

        def _split_csv(raw: str) -> tuple[str, ...]:
            return tuple() if not raw else tuple(raw.split(","))

        return tuple(
            FrostRecheckRecord(
                recheck_key=str(r["recheck_key"]),
                epoch_id=int(r["epoch_id"]),
                policy_version=int(r["policy_version"]),
                expected_policy_version=int(r["expected_policy_version"]),
                payload_hash=str(r["payload_hash"]),
                observed_count=int(r["observed_count"]),
                released_plot_ids=_split_csv(str(r["released_plot_ids_csv"])),
                retained_plot_ids=_split_csv(str(r["retained_plot_ids_csv"])),
                restricted_plot_ids=_split_csv(str(r["restricted_plot_ids_csv"])),
                idempotent_replay=False,
                status=str(r["status"]),
                created_ts=int(r["created_ts"]),
            )
            for r in rows
        )

    @staticmethod
    def _csv(items: Sequence[str]) -> str:
        return ",".join(items)

    def get_frost_recheck(self, recheck_key: str) -> FrostRecheckRecord | None:
        """Look up a stored recheck receipt by key without opening a write transaction."""
        row = self._conn.execute(
            "SELECT * FROM frost_rechecks WHERE recheck_key = ?", (recheck_key,)
        ).fetchone()
        if row is None:
            return None

        def _split(raw: str) -> tuple[str, ...]:
            return tuple() if not raw else tuple(raw.split(","))

        return FrostRecheckRecord(
            recheck_key=str(row["recheck_key"]),
            epoch_id=int(row["epoch_id"]),
            policy_version=int(row["policy_version"]),
            expected_policy_version=int(row["expected_policy_version"]),
            payload_hash=str(row["payload_hash"]),
            observed_count=int(row["observed_count"]),
            released_plot_ids=_split(str(row["released_plot_ids_csv"])),
            retained_plot_ids=_split(str(row["retained_plot_ids_csv"])),
            restricted_plot_ids=_split(str(row["restricted_plot_ids_csv"])),
            idempotent_replay=True,
            status=str(row["status"]),
            created_ts=int(row["created_ts"]),
        )

    def apply_frost_recheck(
        self,
        recheck_key: str,
        expected_policy_version: int,
        payload_hash: str,
        observed_plot_ids: Sequence[str],
    ) -> FrostRecheckOutcome:
        """Apply one frost recheck atomically.

        Conservative per-plot release rule: only plots explicitly observed in this
        recheck may be released; every other restricted plot keeps its last valid
        hold basis. A stale ``expected_policy_version`` is fenced, a reused key with
        a different payload is rejected wholesale, and an identical replay returns
        the original receipt without a new epoch or release credentials.
        """
        now_ts = int(time.time())
        observed = tuple(dict.fromkeys(str(pid) for pid in observed_plot_ids))
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self._conn.execute(
                "SELECT * FROM frost_rechecks WHERE recheck_key = ?", (recheck_key,)
            ).fetchone()
            if existing is not None:
                if str(existing["payload_hash"]) != payload_hash:
                    raise IdempotencyConflictError(
                        f"recheck_key={recheck_key} already submitted with different payload_hash"
                    )

                def _split(raw: str) -> tuple[str, ...]:
                    return tuple() if not raw else tuple(raw.split(","))

                receipt = FrostRecheckRecord(
                    recheck_key=str(existing["recheck_key"]),
                    epoch_id=int(existing["epoch_id"]),
                    policy_version=int(existing["policy_version"]),
                    expected_policy_version=int(existing["expected_policy_version"]),
                    payload_hash=str(existing["payload_hash"]),
                    observed_count=int(existing["observed_count"]),
                    released_plot_ids=_split(str(existing["released_plot_ids_csv"])),
                    retained_plot_ids=_split(str(existing["retained_plot_ids_csv"])),
                    restricted_plot_ids=_split(str(existing["restricted_plot_ids_csv"])),
                    idempotent_replay=True,
                    status=str(existing["status"]),
                    created_ts=int(existing["created_ts"]),
                )
                self._conn.execute("COMMIT")
                return FrostRecheckOutcome(
                    recheck_key=receipt.recheck_key,
                    epoch_id=receipt.epoch_id,
                    policy_version=receipt.policy_version,
                    expected_policy_version=receipt.expected_policy_version,
                    payload_hash=receipt.payload_hash,
                    observed_count=receipt.observed_count,
                    released_plot_ids=receipt.released_plot_ids,
                    retained_plot_ids=receipt.retained_plot_ids,
                    restricted_plot_ids=receipt.restricted_plot_ids,
                    idempotent_replay=True,
                    status=receipt.status,
                    receipt=receipt,
                )

            active_row = self._conn.execute(
                "SELECT * FROM botanic_epochs WHERE status = 'active' ORDER BY epoch_id DESC LIMIT 1"
            ).fetchone()
            if active_row is None:
                raise RuntimeError("Missing active epoch during frost recheck")
            current_ver = int(active_row["policy_version"])
            if expected_policy_version != current_ver:
                raise OptimisticLockConflictError(
                    f"Frost recheck lock failed: expected={expected_policy_version}, active={current_ver}"
                )
            if not observed:
                raise RecheckValidationError("frost recheck must observe at least one plot_id")

            active_rows = self._conn.execute(
                "SELECT * FROM plot_restrictions WHERE active = 1 ORDER BY plot_id ASC, row_id ASC"
            ).fetchall()
            active_by_plot: dict[str, sqlite3.Row] = {}
            for row in active_rows:
                active_by_plot[str(row["plot_id"])] = row
            unknown = sorted(pid for pid in observed if pid not in active_by_plot)
            if unknown:
                raise RecheckValidationError(
                    f"recheck references plots without an active restriction record: {unknown}"
                )

            observed_set = set(observed)
            retained = tuple(
                pid for pid in sorted(active_by_plot) if pid not in observed_set
            )
            released = tuple(sorted(observed_set))

            next_ver = self._next_policy_version()
            cur = self._conn.execute(
                "INSERT INTO botanic_epochs (policy_version, parent_epoch_id, status, weights_json, "
                "grand_score_dec, reduction_digest, note, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    next_ver, int(active_row["epoch_id"]), "active",
                    str(active_row["weights_json"]), str(active_row["grand_score_dec"]),
                    str(active_row["reduction_digest"]), f"frost_recheck:{recheck_key}", now_ts,
                ),
            )
            new_epoch_id = int(cur.lastrowid)

            for pid in released:
                basis = active_by_plot[pid]
                basis_row_id = int(basis["row_id"])
                cur_release = self._conn.execute(
                    "INSERT INTO plot_restrictions (plot_id, shard_id, severity, source, basis_hold_id, "
                    "reason, epoch_id, policy_version, active, superseded_by_row, created_ts) "
                    "VALUES (?, ?, ?, 'recheck_release', ?, ?, ?, ?, 0, NULL, ?)",
                    (
                        pid, str(basis["shard_id"]), str(basis["severity"]),
                        str(basis["basis_hold_id"]),
                        f"released_by_recheck:{recheck_key}",
                        new_epoch_id, next_ver, now_ts,
                    ),
                )
                self._conn.execute(
                    "UPDATE plot_restrictions SET active = 0, superseded_by_row = ? "
                    "WHERE row_id = ? AND active = 1",
                    (int(cur_release.lastrowid), basis_row_id),
                )

            restricted_after = tuple(
                str(r["plot_id"])
                for r in self._conn.execute(
                    "SELECT plot_id FROM plot_restrictions WHERE active = 1 "
                    "GROUP BY plot_id ORDER BY plot_id ASC"
                ).fetchall()
            )
            self._conn.execute(
                "INSERT INTO frost_rechecks (recheck_key, epoch_id, policy_version, expected_policy_version, "
                "payload_hash, observed_count, released_plot_ids_csv, retained_plot_ids_csv, "
                "restricted_plot_ids_csv, status, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'committed', ?)",
                (
                    recheck_key, new_epoch_id, next_ver, expected_policy_version, payload_hash,
                    len(observed), self._csv(released), self._csv(retained),
                    self._csv(restricted_after), now_ts,
                ),
            )
            self._conn.execute("COMMIT")
            receipt = FrostRecheckRecord(
                recheck_key=recheck_key,
                epoch_id=new_epoch_id,
                policy_version=next_ver,
                expected_policy_version=expected_policy_version,
                payload_hash=payload_hash,
                observed_count=len(observed),
                released_plot_ids=released,
                retained_plot_ids=retained,
                restricted_plot_ids=restricted_after,
                idempotent_replay=False,
                status="committed",
                created_ts=now_ts,
            )
            return FrostRecheckOutcome(
                recheck_key=recheck_key,
                epoch_id=new_epoch_id,
                policy_version=next_ver,
                expected_policy_version=expected_policy_version,
                payload_hash=payload_hash,
                observed_count=len(observed),
                released_plot_ids=released,
                retained_plot_ids=retained,
                restricted_plot_ids=restricted_after,
                idempotent_replay=False,
                status="committed",
                receipt=receipt,
            )
        except Exception:
            self._conn.execute("ROLLBACK")
            raise
