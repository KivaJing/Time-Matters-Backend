#!/usr/bin/env python3
"""P0-T01 out-of-order diagnostic for the EXISTING experimental code.

Read-only, Kafka-free, no writes and no need to edit existing source files.
Shows what is already correct and deterministically reproduces remaining gaps.
Requires existing rule_engine/window_finalizer.py, rules.py, state_store.py,
config.json and rule_engine/p0_temporal_evaluator.py from earlier P0 kits.

The exit status is zero when the EXPECTED known gaps are reproduced.  It does
NOT mean the code is fixed. Inspect the three reported statuses.
"""
from __future__ import annotations
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "rule_engine"))
from window_finalizer import WindowFinalizer
from p0_temporal_evaluator import TemporalRuleEvaluator

CFG = json.loads((ROOT / 'rule_engine' / 'config.json').read_text())
RUN = 'p0_live_disorder_diagnostic'
USER = 'p0_disorder_user'


def window(start: int, stress: float, count: int = 2, last_ts: int | None = None) -> dict:
    if last_ts is None:
        last_ts = start + 20000
    return {
        'run_id': RUN, 'user_id': USER,
        'window_start_ms': start, 'window_end_ms': start + 25000,
        'event_count': count, 'last_event_ts_ms': last_ts,
        'craving_avg': 2.0, 'stress_avg': stress,
        'motivation_avg': 8.0, 'self_efficacy_avg': 8.0,
        'craving_max': 2, 'stress_max': int(stress),
        'latest_receptivity': 1,
    }


def future() -> dict:
    return window(100000, 2.0, count=1, last_ts=120000)


def run_case(label: str, starts, states) -> list[dict]:
    f = WindowFinalizer(grace_ms=5000, min_event_count=2, holdback_ms=0)
    for idx, start in enumerate(starts):
        f.ingest(window(start, states[start]), now_ms=idx)
    f.ingest(future(), now_ms=99)
    finalized = f.release(now_ms=100)
    ev = TemporalRuleEvaluator(CFG, min_event_count=2)
    outputs = [ev.accept_finalized(x) for x in finalized]
    assert len(outputs) == 3, (label, outputs)
    assert outputs[-1]['dominant_rule'] == 'R2', (label, outputs)
    print(f"PASS {label}: chronological starts="
          f"{[e['window_start_ms'] for e in finalized]}, last rule=R2")
    return outputs


def known_gap_1_late_old_window() -> None:
    """A valid earlier window can arrive after a later one was finalized.
    The present evaluator refuses it. No streaming reordering/buffer solution yet.
    """
    f = WindowFinalizer(grace_ms=5000, min_event_count=2, holdback_ms=0)
    ev = TemporalRuleEvaluator(CFG, min_event_count=2)
    f.ingest(window(5000, 4.0), now_ms=0)
    f.ingest(window(10000, 6.5), now_ms=1)
    f.ingest(future(), now_ms=2)
    for x in f.release(now_ms=3):
        ev.accept_finalized(x)
    # A legitimately earlier already-complete window appears later in CHANGES.
    f.ingest(window(0, 2.0), now_ms=4)
    late = f.release(now_ms=5)
    assert len(late) == 1
    try:
        ev.accept_finalized(late[0])
    except ValueError as e:
        if 'non-increasing' not in str(e):
            raise
        print('KNOWN_GAP A: late older finalized window is rejected instead of '
              'being correctly ordered in trajectory history')
    else:
        raise AssertionError('Expected event-time-order failure did not occur')


def known_gap_2_premature_final() -> None:
    """A max-seen timestamp is not enough to prove all corrections arrived."""
    f = WindowFinalizer(grace_ms=5000, min_event_count=2, holdback_ms=0)
    f.ingest(window(0, 4.0, count=2), now_ms=0)
    f.ingest(future(), now_ms=1)
    out = f.release(now_ms=2)
    assert len(out) == 1 and out[0]['event_count'] == 2, out
    f.ingest(window(0, 7.6667, count=3, last_ts=22000), now_ms=3)
    assert f.stats['updates_after_finalization'] == 1, f.stats
    print('KNOWN_GAP B: later corrected count=3 snapshot ignored because '
          'count=2 window was already finalized')


def main() -> None:
    states = {0: 2.0, 5000: 4.0, 10000: 6.5}
    run_case('ordered snapshots', [0, 5000, 10000], states)
    run_case('shuffled but complete batch', [10000, 0, 5000], states)
    known_gap_1_late_old_window()
    known_gap_2_premature_final()
    print('\nDIAGNOSTIC COMPLETE: 2 nominal cases PASS; 2 KNOWN_GAPS reproduced.')
    print('IMPORTANT: NOT a fix, not a source-watermark proof, not a Kafka test.')


if __name__ == '__main__':
    main()
