"""Data contracts for post-frost per-plot rechecks and conservative release arbitration."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class PlotRecheckObservation:
    """One field recheck observation for a previously frost-restricted plot."""

    plot_id: str
    shard_id: str
    recheck_ts: int
    recovered: bool
    note: str = ""

    @classmethod
    def from_mapping(cls, raw: dict[str, object]) -> "PlotRecheckObservation":
        return cls(
            plot_id=str(raw["plot_id"]),
            shard_id=str(raw["shard_id"]),
            recheck_ts=int(raw["recheck_ts"]),
            recovered=bool(raw["recovered"]),
            note=str(raw.get("note", "")),
        )

    def canonical_tuple(self) -> tuple[str, str, int, bool, str]:
        return (self.plot_id, self.shard_id, self.recheck_ts, self.recovered, self.note)


@dataclass(frozen=True)
class RecheckArbitration:
    """Deterministic per-plot release decision for one recheck submission."""

    recheck_key: str
    observed_plot_ids: tuple[str, ...]
    released_plot_ids: tuple[str, ...]
    retained_plot_ids: tuple[str, ...]
    restricted_plot_ids: tuple[str, ...]
    payload_hash: str
