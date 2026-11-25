"""Experimental bounded-lateness finalizer for ksqlDB EMIT CHANGES windows.

IMPORTANT: validation-only component, not yet restart-safe.  Its watermark is
based on source event timestamps observed in downstream aggregate changelogs;
that is not an authoritative source watermark.  A wall-clock holdback reduces
(but does not eliminate) races between output partitions.  Validate under
out-of-order, late, multi-partition and restart scenarios before production.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

GroupKey = Tuple[str, str]
WindowKey = Tuple[str, str, int, int]


@dataclass
class WindowSnapshot:
    event: Dict[str, Any]
    last_received_ms: int
    max_event_count: int
    latest_event_ts_ms: int


class WindowFinalizer:
    def __init__(self, grace_ms: int = 5000, min_event_count: int = 2,
                 holdback_ms: int = 2000) -> None:
        if grace_ms < 0 or min_event_count < 1 or holdback_ms < 0:
            raise ValueError("grace_ms and holdback_ms must be >= 0; min_event_count >= 1")
        self.grace_ms = grace_ms
        self.min_event_count = min_event_count
        self.holdback_ms = holdback_ms
        self.pending: Dict[WindowKey, WindowSnapshot] = {}
        self.watermarks: Dict[GroupKey, int] = {}
        self.finalized: set[WindowKey] = set()
        self.stats = {
            "new_windows": 0,
            "updated_windows": 0,
            "duplicate_updates": 0,
            "stale_updates": 0,
            "updates_after_finalization": 0,
            "finalized": 0,
            "filtered_low_count": 0,
        }

    @staticmethod
    def _key(event: Dict[str, Any]) -> WindowKey:
        return (
            str(event["run_id"]), str(event["user_id"]),
            int(event["window_start_ms"]), int(event["window_end_ms"]),
        )

    def ingest(self, event: Dict[str, Any], now_ms: int) -> None:
        key = self._key(event)
        group = key[:2]
        if key[3] <= key[2]:
            raise ValueError("window_end_ms must be > window_start_ms")
        count = int(event["event_count"])
        if count <= 0:
            raise ValueError("event_count must be positive")
        source_ts = int(event["last_event_ts_ms"])
        self.watermarks[group] = max(source_ts, self.watermarks.get(group, source_ts))

        if key in self.finalized:
            self.stats["updates_after_finalization"] += 1
            return
        existing = self.pending.get(key)
        if existing is None:
            self.pending[key] = WindowSnapshot(dict(event), now_ms, count, source_ts)
            self.stats["new_windows"] += 1
        elif count > existing.max_event_count or (count == existing.max_event_count and source_ts > existing.latest_event_ts_ms):
            self.pending[key] = WindowSnapshot(dict(event), now_ms, count, source_ts)
            self.stats["updated_windows"] += 1
        elif count == existing.max_event_count and source_ts == existing.latest_event_ts_ms:
            # Identical (count, timestamp) can represent a re-delivery.  For a
            # genuine correction at identical count and event-time, upstream
            # must provide an explicit monotonic revision/offset to order it.
            self.stats["duplicate_updates"] += 1
        else:
            self.stats["stale_updates"] += 1

    def release(self, now_ms: int) -> List[Dict[str, Any]]:
        """Release eligible windows, ordered within each (run_id,user_id) group."""
        eligible: List[WindowKey] = []
        for key, snap in self.pending.items():
            group = key[:2]
            event_time_closed = self.watermarks.get(group, -1) >= key[3] + self.grace_ms
            arrival_settled = now_ms - snap.last_received_ms >= self.holdback_ms
            if event_time_closed and arrival_settled:
                eligible.append(key)
        eligible.sort(key=lambda k: (k[0], k[1], k[2], k[3]))
        output = []
        for key in eligible:
            snap = self.pending.pop(key)
            self.finalized.add(key)
            if snap.max_event_count < self.min_event_count:
                self.stats["filtered_low_count"] += 1
                continue
            event = dict(snap.event)
            event["finalization_reason"] = "observed_event_time_watermark"
            event["finalized_at_ms"] = now_ms
            event["source_window_id"] = f"{key[0]}:{key[1]}:{key[2]}:{key[3]}"
            output.append(event)
            self.stats["finalized"] += 1
        return output

    def remaining(self) -> int:
        return len(self.pending)
