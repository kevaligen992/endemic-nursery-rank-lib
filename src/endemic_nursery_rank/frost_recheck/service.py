"""Post-frost recheck arbitration over the per-plot restriction ledger.

The service implements the conservative release rule required by the conservation
workflow: a restricted plot is released only when a recheck explicitly observes it
as recovered. Plots that have not been re-tested never lose their last valid hold
basis, even when other plots in the same affected shard/patch are cleared.
"""

from __future__ import annotations

import hashlib
import json
from typing import Sequence

from endemic_nursery_rank.botanic_wal_db import RecheckValidationError

from .contracts import PlotRecheckObservation, RecheckArbitration


class FrostRecheckService:
    """Arbitrates per-plot frost rechecks against the active restriction ledger."""

    @staticmethod
    def compute_payload_hash(
        recheck_key: str,
        observations: Sequence[PlotRecheckObservation],
    ) -> str:
        """Hash the semantic recheck payload for idempotent replay detection.

        The optimistic-lock version is fencing metadata and deliberately excluded:
        identical content replayed under a stale version must keep the original
        receipt instead of being mistaken for a different payload.
        """
        payload = {
            "recheck_key": recheck_key,
            "observations": [
                list(item.canonical_tuple())
                for item in sorted(observations, key=lambda entry: entry.plot_id)
            ],
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    @staticmethod
    def arbitrate(
        recheck_key: str,
        observations: Sequence[PlotRecheckObservation],
        active_restricted_plot_ids: Sequence[str],
    ) -> RecheckArbitration:
        """Decide which restricted plots are released and which remain restricted.

        Only plots observed with ``recovered=True`` are release candidates. Every
        other currently restricted plot (including observed-but-not-recovered and
        never-observed plots) stays on the restricted list.
        """
        restricted = tuple(sorted({str(pid) for pid in active_restricted_plot_ids}))
        restricted_set = set(restricted)

        deduped: dict[str, PlotRecheckObservation] = {}
        for item in observations:
            if item.plot_id in deduped:
                raise RecheckValidationError(
                    f"duplicate recheck observation for plot_id={item.plot_id}"
                )
            deduped[item.plot_id] = item

        if not deduped:
            raise RecheckValidationError("frost recheck must carry at least one observation")

        unknown = sorted(pid for pid in deduped if pid not in restricted_set)
        if unknown:
            raise RecheckValidationError(
                f"recheck references plots without an active restriction record: {unknown}"
            )

        observed_recovered = tuple(
            sorted(pid for pid, item in deduped.items() if item.recovered)
        )
        observed_unrecovered = tuple(
            sorted(pid for pid, item in deduped.items() if not item.recovered)
        )
        released = observed_recovered
        retained = tuple(
            sorted((restricted_set - set(observed_recovered)))
        )
        restricted_after = retained
        payload_hash = FrostRecheckService.compute_payload_hash(
            recheck_key, tuple(deduped.values())
        )
        return RecheckArbitration(
            recheck_key=recheck_key,
            observed_plot_ids=tuple(sorted(deduped.keys())),
            released_plot_ids=released,
            retained_plot_ids=retained,
            restricted_plot_ids=restricted_after,
            payload_hash=payload_hash,
        )
