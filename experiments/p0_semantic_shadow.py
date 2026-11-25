#!/usr/bin/env python3
"""P0-T01: read isolated existing CHANGES topic, call real semantic rules.

READ ONLY: no producers, no Kafka commits, no changes to current services.
Requires previous kit's rule_engine/window_finalizer.py.
"""
import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "rule_engine"))
sys.path.insert(0, str(ROOT / "experiments"))

from window_finalizer import WindowFinalizer
from p0_temporal_evaluator import TemporalRuleEvaluator
from p0_validate_changelog_finalizer import fetch_records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id", help="Prior isolated run ID (e.g. p0_window_test_c717e524)")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="risk_windows_p0_changes_min1")
    parser.add_argument("--holdback-ms", type=int, default=500)
    parser.add_argument("--timeout", type=float, default=20.0)
    args = parser.parse_args()

    with (ROOT / "rule_engine" / "config.json").open(encoding="utf-8") as f:
        config = json.load(f)

    rows = fetch_records(args.bootstrap, args.topic, args.run_id, args.timeout)
    if not rows:
        raise SystemExit("FAIL: no matching CHANGES records")

    finalizer = WindowFinalizer(grace_ms=5000, min_event_count=2,
                                holdback_ms=args.holdback_ms)
    # Previous kit interprets this as monotonic elapsed ms.  The output
    # finalized_at_ms is NOT a Unix epoch time and MUST NOT be used for latency.
    virtual_start_ms = int(time.monotonic() * 1000)
    for row in rows:
        finalizer.ingest(row, now_ms=virtual_start_ms)
    finalized = finalizer.release(now_ms=virtual_start_ms + args.holdback_ms + 1)

    evaluator = TemporalRuleEvaluator(config, min_event_count=2)
    processed = [evaluator.accept_finalized(row) for row in finalized]
    r1 = [row for row in processed if row["dominant_rule"] == "R1"]
    exact = [row for row in processed
             if row["event_count"] == 3 and
             abs(row["craving_avg"] - (23.0 / 3.0)) < 0.001 and
             abs(row["stress_avg"] - (23.0 / 3.0)) < 0.001]
    unique_ids = {(row["run_id"], row["user_id"], row["window_start_ms"])
                  for row in processed}
    report = {
        "run_id": args.run_id,
        "source_topic": args.topic,
        "changelog_updates": len(rows),
        "finalized_windows": len(finalized),
        "evaluated_windows": evaluator.evaluated_count,
        "pending_windows": finalizer.remaining(),
        "filtered_low_count": finalizer.stats["filtered_low_count"],
        "updated_windows": finalizer.stats["updated_windows"],
        "duplicate_final_windows": len(unique_ids) != len(processed),
        "r1_dominant_windows": len(r1),
        "target_three_observation_windows": len(exact),
        "target_window": exact[0] if exact else None,
        "rule_breakdown": {},
        "output_wallclock_epoch_ms": time.time_ns() // 1000000,
        "caveat": (
            "Read-only offline snapshot. This is actual rules.py evaluation but "
            "NOT yet a live engine integration, a recovered state store, or an "
            "authoritative partition-aware event-time watermark."
        ),
    }
    for row in processed:
        k = row["dominant_rule"] or "NONE"
        report["rule_breakdown"][k] = report["rule_breakdown"].get(k, 0) + 1

    print(json.dumps(report, ensure_ascii=False, indent=2))
    assert not report["duplicate_final_windows"], "duplicate semantic input window"
    assert report["target_three_observation_windows"] == 1, "target aggregate missing"
    assert any(c.get("rule_id") == "R1"
               for c in exact[0]["all_candidates"]), "R1 absent on finalized window"
    assert exact[0]["dominant_rule"] == "R1", "R1 unexpectedly not dominant"
    assert evaluator.evaluated_count == len(finalized)
    print("PASS: finalized CHANGES snapshots reach real evaluate_rules() with R1")


if __name__ == "__main__":
    main()
