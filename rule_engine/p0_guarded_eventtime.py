"""P0-T01 guarded event-time implementation (isolated reference code).

Important contract: window closure requires an EXPLICIT VERIFIED watermark for
(run_id, user_id). Changelog timestamps (including MAX(last_event_ts_ms)) do NOT
constitute proof that all earlier aggregate corrections have arrived.

The caller MUST derive this watermark from validated upstream progress/fencing.
This module intentionally does not invent a production watermark. Suitable for
controlled finished-run archive replays and deterministic unit tests.

This code does NOT replace the production rule_engine or Kafka consumer.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import Any, Dict, List, Tuple

Group = Tuple[str, str]
Window = Tuple[str, str, int, int]


@dataclass
class _Snapshot:
    event: Dict[str, Any]
    count: int
    source_max_ts: int
    received_at_ms: int


class GuardedWindowFinalizer:
    """Merge CHANGES; close only after an externally VERIFIED event-time fence.

    Note: an event arriving after its watermark has already passed is audited,
    not retroactively inserted. Such a violation must fail strict verification.
    The upstream fence must represent the COMPLETE CHANGES output for the group.
    """

    def __init__(self, grace_ms: int = 5000, min_event_count: int = 2):
        if grace_ms < 0 or min_event_count < 1:
            raise ValueError('grace_ms >= 0 and min_event_count >= 1 required')
        self.grace_ms = int(grace_ms)
        self.min_event_count = int(min_event_count)
        self.pending: Dict[Window, _Snapshot] = {}
        self.fences: Dict[Group, int] = {}
        self.closed: set[Window] = set()
        self.last_released_start: Dict[Group, int] = {}
        self.stats = Counter()
        self.audit: List[Dict[str, Any]] = []

    @staticmethod
    def key(event: Dict[str, Any]) -> Window:
        return (str(event['run_id']), str(event['user_id']),
                int(event['window_start_ms']), int(event['window_end_ms']))

    def _audit(self, name: str, key: Window, **details) -> None:
        self.stats[name] += 1
        self.audit.append({'outcome': name, 'window_key': list(key), **details})

    def ingest(self, event: Dict[str, Any], received_at_ms: int = 0) -> str:
        key = self.key(event)
        group = key[:2]
        if key[3] <= key[2]:
            raise ValueError('Invalid window end <= start')
        count = int(event['event_count'])
        ts = int(event['last_event_ts_ms'])
        if count <= 0 or ts < key[2] or ts >= key[3]:
            raise ValueError('Invalid aggregate count or source timestamp')
        if key in self.closed:
            self._audit('update_after_close', key, count=count)
            return 'update_after_close'
        if key[2] <= self.last_released_start.get(group, -10**30):
            self._audit('older_window_after_release', key, count=count)
            return 'older_window_after_release'
        # A watermark advanced past a window that was not yet seen: reject and
        # record the fence violation, rather than silently corrupting trajectories.
        if self.fences.get(group, -10**30) > key[3] + self.grace_ms:
            self._audit('new_window_beyond_fence', key, count=count)
            return 'new_window_beyond_fence'
        cur = self.pending.get(key)
        if cur is None:
            self.pending[key] = _Snapshot(dict(event), count, ts, int(received_at_ms))
            self.stats['new_windows'] += 1
            return 'new'
        if (count, ts) > (cur.count, cur.source_max_ts):
            self.pending[key] = _Snapshot(dict(event), count, ts, int(received_at_ms))
            self.stats['updated_windows'] += 1
            return 'updated'
        if (count, ts) == (cur.count, cur.source_max_ts):
            # Equal revision identifiers are not evidence of identical payloads.
            # Detect non-identical snapshots and request an upstream revision ID.
            if event != cur.event:
                self._audit('ambiguous_equal_revision', key, count=count)
                return 'ambiguous_equal_revision'
            self.stats['duplicate_updates'] += 1
            return 'duplicate'
        self.stats['stale_updates'] += 1
        return 'stale'

    def advance_verified_watermark(self, run_id: str, user_id: str,
                                   event_time_ms: int, *, proof: str) -> None:
        """Raise safe-time fence only when caller validated input completeness.

        `proof` is logged for the test audit. Merely passing a string is NOT
        an authoritative watermark. The caller must validate this externally.
        """
        if not proof:
            raise ValueError('Watermark must reference a progress proof')
        group = (str(run_id), str(user_id))
        w = int(event_time_ms)
        if w < self.fences.get(group, -10**30):
            raise ValueError('Watermark may not decrease')
        self.fences[group] = w
        self.audit.append({'outcome': 'watermark_advanced',
                           'group': list(group), 'event_time_ms': w, 'proof': str(proof)})

    def release(self, wallclock_ms: int = 0) -> List[Dict[str, Any]]:
        # Strict '>' matches Kafka Streams window-close rule.
        eligible = [k for k in self.pending
                    if self.fences.get(k[:2], -10**30) > k[3] + self.grace_ms]
        eligible.sort(key=lambda k: (k[0], k[1], k[2], k[3]))
        out = []
        for key in eligible:
            snap = self.pending.pop(key)
            self.closed.add(key)
            self.last_released_start[key[:2]] = key[2]
            if snap.count < self.min_event_count:
                self._audit('low_count_filtered', key, count=snap.count)
                continue
            event = dict(snap.event)
            event.update({
                'source_window_id': ':'.join(map(str, key)),
                'finalization_reason': 'explicit_verified_watermark',
                'finalized_at_epoch_ms': int(wallclock_ms),
            })
            out.append(event)
            self.stats['finalized_windows'] += 1
        return out

    def unresolved_count(self) -> int:
        return len(self.pending)

    def report(self) -> Dict[str, Any]:
        return {
            'pending': len(self.pending), 'closed': len(self.closed),
            'fences': [{'group': list(g), 'ts': t} for g, t in self.fences.items()],
            'stats': dict(self.stats), 'audit': list(self.audit),
            'safety': 'Watermarks MUST be externally verified; no automatic CHANGES timestamp inference.'
        }


class _ConsecutiveStateStore:
    """Wrap StateStore, resetting trajectory history when 5-s hopping steps gap.

    `rules.py` calls add_history() internally, so this keeps the original rules
    unchanged while ensuring its 3-window trajectory really is consecutive.
    """
    def __init__(self, config: dict, advance_ms: int):
        from state_store import StateStore
        self.original = StateStore(config)
        self.advance_ms = advance_ms
        self.gaps = 0

    def add_history(self, user_id: str, event: dict):
        hist = self.original.history.get(user_id)
        if hist:
            last = int(hist[-1]['window_start_ms'])
            new = int(event['window_start_ms'])
            if new - last != self.advance_ms:
                hist.clear()
                self.gaps += 1
        return self.original.add_history(user_id, event)

    def __getattr__(self, name):
        return getattr(self.original, name)


class OrderedSemanticEngine:
    """Evaluate real rules.py only on strictly ordered, closed windows."""
    def __init__(self, config: dict, advance_ms: int = 5000, grace_ms: int = 5000,
                 min_event_count: int = 2):
        if advance_ms < 1:
            raise ValueError('advance_ms must be positive')
        self.config = config
        self.finalizer = GuardedWindowFinalizer(grace_ms, min_event_count)
        self.advance_ms = advance_ms
        self.states: Dict[Group, _ConsecutiveStateStore] = {}
        self.last_start: Dict[Group, int] = {}
        self.records: List[Dict[str, Any]] = []

    def on_change(self, event: dict, received_at_ms: int = 0) -> str:
        return self.finalizer.ingest(event, received_at_ms)

    def advance_verified_watermark(self, run_id: str, user_id: str,
                                   event_time_ms: int, *, proof: str):
        self.finalizer.advance_verified_watermark(run_id, user_id, event_time_ms, proof=proof)

    def release(self, wallclock_ms: int = 0) -> List[Dict[str, Any]]:
        from rules import evaluate_rules
        result = []
        for event in self.finalizer.release(wallclock_ms):
            group = (str(event['run_id']), str(event['user_id']))
            start = int(event['window_start_ms'])
            if start <= self.last_start.get(group, -10**30):
                raise RuntimeError(f'Event-time ordering contract violated: {group} @ {start}')
            self.last_start[group] = start
            if group not in self.states:
                self.states[group] = _ConsecutiveStateStore(self.config, self.advance_ms)
            evaluated = evaluate_rules(event, self.config, self.states[group])
            row = {
                'run_id': group[0], 'user_id': group[1],
                'window_start_ms': start,
                'window_end_ms': int(event['window_end_ms']),
                'event_count': int(event['event_count']),
                'stress_avg': float(event['stress_avg']),
                'craving_avg': float(event['craving_avg']),
                'dominant_rule': evaluated['rule_id'] if evaluated else None,
                'all_rules': [x['rule_id'] for x in evaluated['all_candidates']] if evaluated else [],
                'source_window_id': event['source_window_id'],
                'finalized_at_epoch_ms': event['finalized_at_epoch_ms'],
            }
            self.records.append(row)
            result.append(row)
        return result
