"""Tests for frost recheck WAL semantics: idempotency, fencing, rollback restore, and audit trail."""

from __future__ import annotations

import unittest

from endemic_nursery_rank.botanic_wal_db import (
    BotanicWalDbService,
    IdempotencyConflictError,
    OptimisticLockConflictError,
    RecheckValidationError,
)


def _seed_restrictions(db: BotanicWalDbService, plot_ids: tuple[str, ...], shard: str = "shard_frost_a") -> None:
    db._conn.execute("BEGIN IMMEDIATE")
    try:
        for idx, plot_id in enumerate(plot_ids):
            db._conn.execute(
                "INSERT INTO plot_restrictions (plot_id, shard_id, severity, source, basis_hold_id, "
                "reason, epoch_id, policy_version, active, superseded_by_row, created_ts) "
                "VALUES (?, ?, 'quarantined', 'hold_seed', ?, 'extreme_frost', 1, 1, 1, NULL, ?)",
                (plot_id, shard, f"hold_1_{shard}", 1767300000 + idx),
            )
        db._conn.execute("COMMIT")
    except Exception:
        db._conn.execute("ROLLBACK")
        raise


class TestFrostRecheckLedger(unittest.TestCase):
    def setUp(self) -> None:
        self.db = BotanicWalDbService(":memory:")
        _seed_restrictions(self.db, ("PLT-A", "PLT-B", "PLT-C", "PLT-D"))

    def tearDown(self) -> None:
        self.db.close()

    def test_recheck_releases_only_observed_plots_and_keeps_basis_for_rest(self) -> None:
        outcome = self.db.apply_frost_recheck(
            recheck_key="rc_01",
            expected_policy_version=1,
            payload_hash="hash_01",
            observed_plot_ids=("PLT-A", "PLT-B"),
        )
        self.assertFalse(outcome.idempotent_replay)
        self.assertEqual(outcome.policy_version, 2)
        self.assertEqual(outcome.released_plot_ids, ("PLT-A", "PLT-B"))
        self.assertEqual(outcome.retained_plot_ids, ("PLT-C", "PLT-D"))
        self.assertEqual(outcome.restricted_plot_ids, ("PLT-C", "PLT-D"))

        active = self.db.list_restricted_plots()
        self.assertEqual(tuple(row.plot_id for row in active), ("PLT-C", "PLT-D"))
        for row in active:
            self.assertEqual(row.basis_hold_id, "hold_1_shard_frost_a")
            self.assertEqual(row.source, "hold_seed")

        # Full audit trail preserves the release records and the original rows.
        history = self.db.list_restricted_plots(include_inactive=True)
        self.assertEqual(len(history), 6)
        release_rows = [row for row in history if row.source == "recheck_release"]
        self.assertEqual({row.plot_id for row in release_rows}, {"PLT-A", "PLT-B"})
        self.assertEqual({row.active for row in release_rows}, {0})

    def test_identical_replay_returns_original_receipt_without_new_version(self) -> None:
        first = self.db.apply_frost_recheck(
            "rc_same", 1, "hash_same", ("PLT-A",)
        )
        second = self.db.apply_frost_recheck(
            "rc_same", first.policy_version, "hash_same", ("PLT-A",)
        )
        self.assertTrue(second.idempotent_replay)
        self.assertEqual(second.epoch_id, first.epoch_id)
        self.assertEqual(second.policy_version, first.policy_version)
        self.assertEqual(second.status, "committed")
        self.assertEqual(second.released_plot_ids, first.released_plot_ids)
        # No extra epoch was created by the replay.
        self.assertEqual(
            len([e for e in self.db.list_epochs() if e.note.startswith("frost_recheck:")]),
            1,
        )

    def test_same_key_different_payload_is_rejected_wholesale(self) -> None:
        self.db.apply_frost_recheck("rc_conf", 1, "hash_v1", ("PLT-A",))
        with self.assertRaises(IdempotencyConflictError):
            self.db.apply_frost_recheck("rc_conf", 2, "hash_v2", ("PLT-B",))
        # The failed attempt must not change the restricted list or version chain.
        self.assertEqual(
            tuple(row.plot_id for row in self.db.list_restricted_plots()),
            ("PLT-B", "PLT-C", "PLT-D"),
        )
        self.assertEqual(self.db.get_active_epoch().policy_version, 2)

    def test_stale_policy_version_fenced_without_mutation(self) -> None:
        with self.assertRaises(OptimisticLockConflictError):
            self.db.apply_frost_recheck(
                "rc_stale", expected_policy_version=99, payload_hash="h",
                observed_plot_ids=("PLT-A",),
            )
        self.assertEqual(
            len(tuple(row.plot_id for row in self.db.list_restricted_plots())),
            4,
        )

    def test_unknown_plot_rejected_and_rolls_back_transaction(self) -> None:
        with self.assertRaises(RecheckValidationError):
            self.db.apply_frost_recheck(
                "rc_unknown", 1, "h", ("PLT-A", "PLT-MISSING")
            )
        self.assertEqual(
            tuple(row.plot_id for row in self.db.list_restricted_plots()),
            ("PLT-A", "PLT-B", "PLT-C", "PLT-D"),
        )
        self.assertEqual(self.db.list_frost_rechecks(), ())

    def test_empty_observation_rejected(self) -> None:
        with self.assertRaises(RecheckValidationError):
            self.db.apply_frost_recheck("rc_empty", 1, "h", ())

    def test_rollback_restores_pre_target_restrictions_and_keeps_all_records(self) -> None:
        first = self.db.apply_frost_recheck(
            "rc_rb_1", 1, "h1", ("PLT-A", "PLT-B")
        )
        self.assertEqual(first.policy_version, 2)
        second = self.db.apply_frost_recheck(
            "rc_rb_2", 2, "h2", ("PLT-C",)
        )
        self.assertEqual(second.policy_version, 3)
        self.assertEqual(
            tuple(row.plot_id for row in self.db.list_restricted_plots()),
            ("PLT-D",),
        )

        rb = self.db.rollback_to_epoch(target_epoch_id=2, reason="undo_second_recheck")
        self.assertEqual(rb.new_policy_version, 4)
        self.assertEqual(rb.rolled_back_recheck_keys, ("rc_rb_2",))
        # No hold-seed rows were created after epoch 2; only release bookkeeping exists there.
        self.assertEqual(rb.deactivated_restriction_rows, 0)
        # Only C's hold row (released by the rolled-back rc_rb_2 at epoch 3) is restored;
        # A/B stay released because rc_rb_1 belongs to the kept target checkpoint.
        self.assertEqual(rb.restored_restriction_rows, 1)

        active = tuple(row.plot_id for row in self.db.list_restricted_plots())
        # State returns exactly to the post-first-recheck list; PLT-C record is not lost.
        self.assertEqual(active, ("PLT-C", "PLT-D"))
        history = self.db.list_restricted_plots(include_inactive=True)
        self.assertIn("PLT-A", {row.plot_id for row in history})
        self.assertIn("PLT-B", {row.plot_id for row in history})

        receipts = {r.recheck_key: r.status for r in self.db.list_frost_rechecks()}
        self.assertEqual(receipts["rc_rb_1"], "committed")
        self.assertEqual(receipts["rc_rb_2"], "rolled_back")

        # A rolled-back receipt replays as the original receipt without a new credential.
        replay = self.db.apply_frost_recheck("rc_rb_2", 4, "h2", ("PLT-C",))
        self.assertTrue(replay.idempotent_replay)
        self.assertEqual(replay.status, "rolled_back")
        self.assertEqual(self.db.get_active_epoch().policy_version, 4)

    def test_rollback_to_genesis_restores_full_original_restriction_set(self) -> None:
        self.db.apply_frost_recheck("rc_g", 1, "hg", ("PLT-A", "PLT-B", "PLT-C", "PLT-D"))
        self.assertEqual(self.db.list_restricted_plots(), ())
        rb = self.db.rollback_to_epoch(target_epoch_id=1, reason="genesis_restore")
        self.assertEqual(rb.restored_restriction_rows, 4)
        self.assertEqual(
            tuple(row.plot_id for row in self.db.list_restricted_plots()),
            ("PLT-A", "PLT-B", "PLT-C", "PLT-D"),
        )

    def test_rollback_of_commit_seeded_holds_deactivates_and_restores_seed_rows(self) -> None:
        # Simulate a second commit at epoch 2 adding new hold-seeded restrictions.
        self.db._conn.execute("BEGIN IMMEDIATE")
        try:
            for plot_id in ("PLT-E", "PLT-F"):
                self.db._conn.execute(
                    "INSERT INTO plot_restrictions (plot_id, shard_id, severity, source, basis_hold_id, "
                    "reason, epoch_id, policy_version, active, superseded_by_row, created_ts) "
                    "VALUES (?, 'shard_frost_b', 'quarantined', 'hold_seed', 'hold_2_shard_frost_b', "
                    "'extreme_frost', 2, 2, 1, NULL, ?)",
                    (plot_id, 1767301000),
                )
            self.db._conn.execute("COMMIT")
        except Exception:
            self.db._conn.execute("ROLLBACK")
            raise

        rb = self.db.rollback_to_epoch(target_epoch_id=1, reason="drop_second_commit")
        self.assertEqual(rb.deactivated_restriction_rows, 2)
        active_ids = tuple(row.plot_id for row in self.db.list_restricted_plots())
        self.assertEqual(active_ids, ("PLT-A", "PLT-B", "PLT-C", "PLT-D"))
        # No plot record is lost: the deactivated seed rows remain in the audit trail.
        history_ids = {row.plot_id for row in self.db.list_restricted_plots(include_inactive=True)}
        self.assertEqual(history_ids, {"PLT-A", "PLT-B", "PLT-C", "PLT-D", "PLT-E", "PLT-F"})

    def test_repeated_hold_seed_keeps_single_active_row_and_rollback_restores_prior_basis(self) -> None:
        # A second hold seed for PLT-A must supersede, not duplicate, the first hold row.
        self.db.commit_batch(
            commit_key="reseed_commit",
            expected_policy_version=1,
            payload_hash="hash_reseed",
            shard_ids=("shard_frost_a",),
            plot_count=1,
            grand_score_dec="0.0",
            reduction_digest="dig_reseed",
            weights_json='{"soil_ph_w":0.3,"chill_hours_w":0.25,"canopy_ratio_w":0.2,"drainage_idx_w":0.25,"policy_version":2,"step_index":0}',
            restricted_plots=(("PLT-A", "shard_frost_a", "attenuated"),),
        )

        active = self.db.list_restricted_plots()
        self.assertEqual([row.plot_id for row in active], ["PLT-A", "PLT-B", "PLT-C", "PLT-D"])
        plot_a = next(row for row in active if row.plot_id == "PLT-A")
        self.assertEqual(plot_a.basis_hold_id, "hold_2_shard_frost_a")
        self.assertEqual(plot_a.severity, "attenuated")
        self.assertEqual(plot_a.epoch_id, 2)

        rb = self.db.rollback_to_epoch(target_epoch_id=1, reason="undo_reseed")
        restored_a = next(
            row for row in self.db.list_restricted_plots() if row.plot_id == "PLT-A"
        )
        self.assertEqual(restored_a.basis_hold_id, "hold_1_shard_frost_a")
        self.assertEqual(restored_a.severity, "quarantined")
        self.assertEqual(restored_a.epoch_id, 1)
        # Only PLT-A's predecessor hold is restored; B/C/D were never changed after epoch 1.
        self.assertEqual(rb.restored_restriction_rows, 1)


if __name__ == "__main__":
    unittest.main()
