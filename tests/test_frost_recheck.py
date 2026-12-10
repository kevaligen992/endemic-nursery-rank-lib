"""Unit tests for conservative per-plot frost recheck arbitration."""

from __future__ import annotations

import unittest

from endemic_nursery_rank.botanic_wal_db import RecheckValidationError
from endemic_nursery_rank.frost_recheck import (
    FrostRecheckService,
    PlotRecheckObservation,
)


def _obs(plot_id: str, *, recovered: bool, shard_id: str = "shard_frost_a") -> PlotRecheckObservation:
    return PlotRecheckObservation(
        plot_id=plot_id,
        shard_id=shard_id,
        recheck_ts=1767300000,
        recovered=recovered,
        note="field_recheck",
    )


class TestFrostRecheckService(unittest.TestCase):
    def test_partial_arrival_releases_only_observed_recovered_plots(self) -> None:
        restricted = ("PLT-A", "PLT-B", "PLT-C", "PLT-D")
        arbitration = FrostRecheckService.arbitrate(
            recheck_key="recheck_01",
            observations=(
                _obs("PLT-A", recovered=True),
                _obs("PLT-B", recovered=True),
            ),
            active_restricted_plot_ids=restricted,
        )
        self.assertEqual(arbitration.released_plot_ids, ("PLT-A", "PLT-B"))
        # Un-re-tested plots in the same frost patch must not be released together.
        self.assertEqual(arbitration.retained_plot_ids, ("PLT-C", "PLT-D"))
        self.assertEqual(arbitration.restricted_plot_ids, ("PLT-C", "PLT-D"))

    def test_observed_but_unrecovered_plot_stays_restricted(self) -> None:
        arbitration = FrostRecheckService.arbitrate(
            recheck_key="recheck_02",
            observations=(_obs("PLT-A", recovered=False),),
            active_restricted_plot_ids=("PLT-A", "PLT-B"),
        )
        self.assertEqual(arbitration.released_plot_ids, ())
        self.assertEqual(arbitration.restricted_plot_ids, ("PLT-A", "PLT-B"))

    def test_unknown_plot_without_restriction_record_is_rejected(self) -> None:
        with self.assertRaises(RecheckValidationError):
            FrostRecheckService.arbitrate(
                recheck_key="recheck_03",
                observations=(_obs("PLT-GHOST", recovered=True),),
                active_restricted_plot_ids=("PLT-A",),
            )

    def test_duplicate_observation_in_same_submission_rejected(self) -> None:
        with self.assertRaises(RecheckValidationError):
            FrostRecheckService.arbitrate(
                recheck_key="recheck_04",
                observations=(
                    _obs("PLT-A", recovered=True),
                    _obs("PLT-A", recovered=False),
                ),
                active_restricted_plot_ids=("PLT-A",),
            )

    def test_empty_observation_submission_rejected(self) -> None:
        with self.assertRaises(RecheckValidationError):
            FrostRecheckService.arbitrate(
                recheck_key="recheck_05",
                observations=(),
                active_restricted_plot_ids=("PLT-A",),
            )

    def test_payload_hash_stable_for_same_content_and_changes_with_content(self) -> None:
        obs_a = (_obs("PLT-A", recovered=True),)
        hash_a1 = FrostRecheckService.compute_payload_hash("k", obs_a)
        hash_a2 = FrostRecheckService.compute_payload_hash("k", obs_a)
        self.assertEqual(hash_a1, hash_a2)
        hash_b = FrostRecheckService.compute_payload_hash(
            "k", (_obs("PLT-A", recovered=False),)
        )
        self.assertNotEqual(hash_a1, hash_b)
        # Fencing metadata is excluded so a stale-version replay stays the same receipt.
        hash_other_key = FrostRecheckService.compute_payload_hash("k2", obs_a)
        self.assertNotEqual(hash_a1, hash_other_key)


if __name__ == "__main__":
    unittest.main()
