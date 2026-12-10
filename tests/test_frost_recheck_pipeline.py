"""End-to-end tests: frost quarantine seeding, recheck arbitration via pipeline and HTTP API."""

from __future__ import annotations

import json
import tempfile
import pathlib
import unittest

from endemic_nursery_rank.frost_recheck import PlotRecheckObservation
from endemic_nursery_rank.http_api import NurseryHttpApp
from endemic_nursery_rank.pipeline import NurseryRankPipeline
from endemic_nursery_rank.plot_taxon_intake import PlotCandidate

CUTOFF = 1767225600


def _plot(plot_id: str, shard_id: str, frost_logit: float) -> PlotCandidate:
    return PlotCandidate(
        plot_id=plot_id,
        taxon_code="ABIES_BESHHUANENSIS",
        nursery_zone="gaoligong_north",
        shard_id=shard_id,
        survey_ts=CUTOFF - 86400,
        soil_ph=5.8,
        chill_hours=1400.0,
        canopy_ratio=0.6,
        drainage_idx=0.7,
        frost_logit=frost_logit,
        priority_weight=1.2,
    )


def _recheck_body(key: str, observations: list[dict[str, object]], version: int) -> bytes:
    return json.dumps(
        {
            "recheck_key": key,
            "expected_policy_version": version,
            "observations": observations,
        }
    ).encode("utf-8")


class TestFrostRecheckPipeline(unittest.TestCase):
    def setUp(self) -> None:
        self.pipe = NurseryRankPipeline(":memory:")
        self.app = NurseryHttpApp(self.pipe)
        self.plots = (
            _plot("PLT-F1", "shard_frost", -30.0),
            _plot("PLT-F2", "shard_frost", -30.0),
            _plot("PLT-H1", "shard_healthy", 1.0),
            _plot("PLT-H2", "shard_healthy", 1.2),
        )

    def tearDown(self) -> None:
        self.pipe.close()

    def _commit_frost_batch(self, key: str = "frost_batch_01", version: int = 1) -> dict:
        st, res = self.app.dispatch(
            "POST",
            "/api/v1/nursery/commit",
            json.dumps(
                {
                    "commit_key": key,
                    "season_cutoff_ts": CUTOFF,
                    "expected_policy_version": version,
                    "micro_batch_size": 2,
                    "plots": [
                        {
                            "plot_id": p.plot_id,
                            "taxon_code": p.taxon_code,
                            "nursery_zone": p.nursery_zone,
                            "shard_id": p.shard_id,
                            "survey_ts": p.survey_ts,
                            "soil_ph": p.soil_ph,
                            "chill_hours": p.chill_hours,
                            "canopy_ratio": p.canopy_ratio,
                            "drainage_idx": p.drainage_idx,
                            "frost_logit": p.frost_logit,
                            "priority_weight": p.priority_weight,
                        }
                        for p in self.plots
                    ],
                }
            ).encode("utf-8"),
        )
        self.assertEqual(st, 200)
        return res

    def test_commit_seeds_per_plot_restrictions_with_hold_basis(self) -> None:
        res = self._commit_frost_batch()
        self.assertIn("shard_frost", res["quarantined_shards"])
        st, payload = self.app.dispatch("GET", "/api/v1/nursery/restricted-plots")
        self.assertEqual(st, 200)
        self.assertEqual(payload["restricted_plot_ids"], ["PLT-F1", "PLT-F2"])
        for entry in payload["restricted_plots"]:
            self.assertEqual(entry["shard_id"], "shard_frost")
            self.assertEqual(entry["severity"], "quarantined")
            self.assertTrue(entry["basis_hold_id"].startswith("hold_"))
            self.assertEqual(entry["source"], "hold_seed")

    def test_partial_recheck_releases_observed_only_and_keeps_unretested(self) -> None:
        self._commit_frost_batch()
        st, res = self.app.dispatch(
            "POST",
            "/api/v1/nursery/frost-recheck",
            _recheck_body(
                "recheck_partial",
                [
                    {
                        "plot_id": "PLT-F1",
                        "shard_id": "shard_frost",
                        "recheck_ts": CUTOFF + 3600,
                        "recovered": True,
                        "note": "frost_cleared",
                    }
                ],
                version=2,
            ),
        )
        self.assertEqual(st, 200)
        self.assertFalse(res["idempotent_replay"])
        self.assertEqual(res["released_plot_ids"], ["PLT-F1"])
        # The un-re-tested plot in the same patch must remain restricted.
        self.assertEqual(res["restricted_plot_ids"], ["PLT-F2"])
        self.assertEqual(res["retained_plot_ids"], ["PLT-F2"])

        st, payload = self.app.dispatch("GET", "/api/v1/nursery/restricted-plots")
        self.assertEqual(payload["restricted_plot_ids"], ["PLT-F2"])
        basis = payload["restricted_plots"][0]
        self.assertEqual(basis["plot_id"], "PLT-F2")
        self.assertEqual(basis["source"], "hold_seed")

    def test_same_recheck_replay_keeps_receipt_without_new_version(self) -> None:
        self._commit_frost_batch()
        body = _recheck_body(
            "recheck_replay",
            [
                {
                    "plot_id": "PLT-F1",
                    "shard_id": "shard_frost",
                    "recheck_ts": CUTOFF + 3600,
                    "recovered": True,
                }
            ],
            version=2,
        )
        st, first = self.app.dispatch("POST", "/api/v1/nursery/frost-recheck", body)
        self.assertEqual(st, 200)
        st, second = self.app.dispatch("POST", "/api/v1/nursery/frost-recheck", body)
        self.assertEqual(st, 200)
        self.assertTrue(second["idempotent_replay"])
        self.assertEqual(second["epoch_id"], first["epoch_id"])
        self.assertEqual(second["policy_version"], first["policy_version"])
        self.assertEqual(second["released_plot_ids"], first["released_plot_ids"])

    def test_same_key_different_payload_rejected_whole_request(self) -> None:
        self._commit_frost_batch()
        self.app.dispatch(
            "POST",
            "/api/v1/nursery/frost-recheck",
            _recheck_body(
                "recheck_conflict",
                [{"plot_id": "PLT-F1", "shard_id": "shard_frost",
                  "recheck_ts": CUTOFF, "recovered": True}],
                version=2,
            ),
        )
        st, err = self.app.dispatch(
            "POST",
            "/api/v1/nursery/frost-recheck",
            _recheck_body(
                "recheck_conflict",
                [{"plot_id": "PLT-F2", "shard_id": "shard_frost",
                  "recheck_ts": CUTOFF, "recovered": True}],
                version=3,
            ),
        )
        self.assertEqual(st, 409)
        self.assertEqual(err["error"], "IdempotencyConflictError")
        st, payload = self.app.dispatch("GET", "/api/v1/nursery/restricted-plots")
        self.assertEqual(payload["restricted_plot_ids"], ["PLT-F2"])

    def test_stale_policy_version_rejected_with_409(self) -> None:
        self._commit_frost_batch()
        st, err = self.app.dispatch(
            "POST",
            "/api/v1/nursery/frost-recheck",
            _recheck_body(
                "recheck_stale",
                [{"plot_id": "PLT-F1", "shard_id": "shard_frost",
                  "recheck_ts": CUTOFF, "recovered": True}],
                version=1,
            ),
        )
        self.assertEqual(st, 409)
        self.assertEqual(err["error"], "OptimisticLockConflictError")

    def test_late_recheck_for_unrestricted_plot_rejected_without_mutation(self) -> None:
        self._commit_frost_batch()
        st, err = self.app.dispatch(
            "POST",
            "/api/v1/nursery/frost-recheck",
            _recheck_body(
                "recheck_late",
                [{"plot_id": "PLT-H1", "shard_id": "shard_healthy",
                  "recheck_ts": CUTOFF, "recovered": True}],
                version=2,
            ),
        )
        self.assertEqual(st, 400)
        self.assertEqual(err["error"], "RecheckValidationError")
        st, payload = self.app.dispatch("GET", "/api/v1/nursery/restricted-plots")
        self.assertEqual(payload["restricted_plot_ids"], ["PLT-F1", "PLT-F2"])

    def test_rollback_restores_restriction_list_and_late_recheck_cannot_rewrite(self) -> None:
        self._commit_frost_batch()
        st, recheck = self.app.dispatch(
            "POST",
            "/api/v1/nursery/frost-recheck",
            _recheck_body(
                "recheck_rb",
                [{"plot_id": "PLT-F1", "shard_id": "shard_frost",
                  "recheck_ts": CUTOFF, "recovered": True}],
                version=2,
            ),
        )
        self.assertEqual(st, 200)
        recheck_epoch = recheck["epoch_id"]

        st, rb = self.app.dispatch(
            "POST",
            "/api/v1/nursery/rollback",
            json.dumps({"target_epoch_id": 2, "reason": "undo_recheck"}).encode("utf-8"),
        )
        self.assertEqual(st, 200)
        self.assertEqual(rb["rolled_back_recheck_keys"], ["recheck_rb"])
        self.assertEqual(rb["restricted_plot_ids"], ["PLT-F1", "PLT-F2"])

        # Identical content replays under any version return the original receipt
        # without creating a new epoch or release credential.
        st, replay = self.app.dispatch(
            "POST",
            "/api/v1/nursery/frost-recheck",
            _recheck_body(
                "recheck_rb",
                [{"plot_id": "PLT-F1", "shard_id": "shard_frost",
                  "recheck_ts": CUTOFF, "recovered": True}],
                version=recheck["policy_version"],
            ),
        )
        self.assertEqual(st, 200)
        self.assertTrue(replay["idempotent_replay"])
        self.assertEqual(replay["status"], "rolled_back")
        self.assertEqual(replay["epoch_id"], recheck_epoch)
        self.assertEqual(replay["policy_version"], recheck["policy_version"])

        # A genuinely new recheck after rollback can release under the bumped version.
        st, fresh = self.app.dispatch(
            "POST",
            "/api/v1/nursery/frost-recheck",
            _recheck_body(
                "recheck_after_rollback",
                [{"plot_id": "PLT-F2", "shard_id": "shard_frost",
                  "recheck_ts": CUTOFF + 7200, "recovered": True}],
                version=rb["new_policy_version"],
            ),
        )
        self.assertEqual(st, 200)
        self.assertEqual(fresh["restricted_plot_ids"], ["PLT-F1"])

    def test_persistent_db_survives_pipeline_restart_with_full_audit_trail(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(pathlib.Path(tmpdir) / "nursery.sqlite3")
            pipe = NurseryRankPipeline(db_path)
            try:
                pipe.submit_batch(
                    commit_key="persist_01",
                    candidates=self.plots,
                    season_cutoff_ts=CUTOFF,
                    micro_batch_size=2,
                )
                pipe.submit_frost_recheck(
                    recheck_key="persist_rc",
                    observations=(
                        PlotRecheckObservation(
                            plot_id="PLT-F1",
                            shard_id="shard_frost",
                            recheck_ts=CUTOFF,
                            recovered=True,
                        ),
                    ),
                )
            finally:
                pipe.close()

            reopened = NurseryRankPipeline(db_path)
            try:
                restricted = reopened.get_restricted_plots()
                self.assertEqual([row["plot_id"] for row in restricted], ["PLT-F2"])
                snapshot = reopened.get_epochs_snapshot()
                self.assertEqual(
                    {row["recheck_key"] for row in snapshot["frost_rechecks"]},
                    {"persist_rc"},
                )
                ledger = reopened.db.list_restricted_plots(include_inactive=True)
                self.assertIn("PLT-F1", {row.plot_id for row in ledger})
            finally:
                reopened.close()


if __name__ == "__main__":
    unittest.main()
