#!/usr/bin/env python3
"""Local pure-Python semantic-history regression tests. No Kafka needed."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "rule_engine"))
from p0_temporal_evaluator import TemporalRuleEvaluator


def mk(run, user, start, stress=2.0, craving=2.0, count=2):
    return {
        "run_id": run, "user_id": user,
        "window_start_ms": start, "window_end_ms": start + 25000,
        "event_count": count,
        "craving_avg": craving, "stress_avg": stress,
        "motivation_avg": 8.0, "self_efficacy_avg": 8.0,
        "craving_max": int(round(craving)), "stress_max": int(round(stress)),
        "latest_receptivity": 1,
    }


def tests():
    cfg = json.loads((ROOT / "rule_engine" / "config.json").read_text())
    # The trajectory is tested by the original rules.py, not reimplemented here.
    ev = TemporalRuleEvaluator(cfg)
    a = [ev.accept_finalized(mk('rA', 'same_user', st, stress=value))
         for st, value in zip([0, 5000, 10000], [2.0, 4.0, 6.5])]
    assert a[-1]["dominant_rule"] == "R2", a
    print("PASS R2 trajectory on finalized chronological windows")

    b = [ev.accept_finalized(mk('rB', 'same_user', st, stress=value))
         for st, value in zip([0, 5000, 10000], [2.0, 2.0, 2.0])]
    assert all(row["dominant_rule"] != "R2" for row in b), b
    print("PASS same user_id in different run_id cannot contaminate history")

    c = [ev.accept_finalized(mk('rC', 'another_user', st, craving=value))
         for st, value in zip([0, 5000, 10000], [2.0, 4.0, 6.5])]
    assert c[-1]["dominant_rule"] == "R3", c
    print("PASS R3 trajectory isolated by user")

    try:
        ev.accept_finalized(mk('rA', 'same_user', 5000))
    except ValueError as e:
        assert 'non-increasing' in str(e)
    else:
        raise AssertionError('duplicate/out-of-order finalized window went undetected')
    print("PASS duplicate or out-of-order finalized windows are detected")

    try:
        ev.accept_finalized(mk('rD', 'uD', 0, count=1))
    except ValueError as e:
        assert 'low-count' in str(e)
    else:
        raise AssertionError('event_count=1 was evaluated')
    print("PASS single-observation window blocked from semantic evaluation")
    print('ALL 5 SEMANTIC REGRESSION CHECKS PASSED')


if __name__ == '__main__':
    tests()
