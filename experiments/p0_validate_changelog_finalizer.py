#!/usr/bin/env python3
"""Read isolated CHANGES topic and validate Python finalization without publishing.

Run: python3 experiments/p0_validate_changelog_finalizer.py p0_window_test_<id>
No Kafka write operations, commits or changes to running services occur.
"""
import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "rule_engine"))
from window_finalizer import WindowFinalizer


def lower_keys(obj):
    return {str(k).lower(): v for k, v in obj.items()} if isinstance(obj, dict) else {}


def parse_window_key(key):
    if not key:
        return {}
    # ksqlDB JSON windowed key may include trailing framing bytes.
    first = key.split(b"\x00", 1)[0]
    i = first.rfind(b"}")
    if i >= 0:
        first = first[:i + 1]
    try:
        return lower_keys(json.loads(first.decode("utf-8")))
    except (ValueError, UnicodeDecodeError):
        return {}


def fetch_records(bootstrap, topic, run_id, timeout_sec):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": "p0_finalizer_readonly_" + uuid.uuid4().hex[:12],
        "enable.auto.commit": False,
        "enable.partition.eof": False,
    })
    try:
        md = c.list_topics(topic, timeout=10)
        if topic not in md.topics or md.topics[topic].error:
            raise RuntimeError("Missing or failed topic: " + topic)
        assigned = []
        end_offsets = {}
        for pid in sorted(md.topics[topic].partitions):
            tp = TopicPartition(topic, pid)
            low, high = c.get_watermark_offsets(tp, timeout=10, cached=False)
            assigned.append(TopicPartition(topic, pid, low))
            end_offsets[pid] = high
        c.assign(assigned)
        done = {pid for pid, high in end_offsets.items() if high <= next(t.offset for t in assigned if t.partition == pid)}
        items = []
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline and len(done) < len(end_offsets):
            msg = c.poll(0.2)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            pid = msg.partition()
            if msg.offset() + 1 >= end_offsets[pid]:
                done.add(pid)
            if msg.value() is None:
                continue
            try:
                row = lower_keys(json.loads(msg.value().decode("utf-8")))
                row.update(parse_window_key(msg.key()))
            except (ValueError, UnicodeDecodeError):
                continue
            if str(row.get("run_id", "")) == run_id:
                items.append(row)
        if len(done) != len(end_offsets):
            raise RuntimeError(f"Timed out before reaching captured high-water offsets: done={done}, target={end_offsets}")
        return items
    finally:
        c.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    parser.add_argument("--bootstrap", default=os.getenv("BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default="risk_windows_p0_changes_min1")
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--holdback-ms", type=int, default=500)
    args = parser.parse_args()
    rows = fetch_records(args.bootstrap, args.topic, args.run_id, args.timeout)
    if not rows:
        raise SystemExit("FAIL: no matching changelog records")

    finalizer = WindowFinalizer(grace_ms=5000, min_event_count=2,
                                holdback_ms=args.holdback_ms)
    start = int(time.monotonic() * 1000)
    for row in rows:
        finalizer.ingest(row, now_ms=start)
    final = finalizer.release(now_ms=start + args.holdback_ms + 1)

    count3 = [row for row in final if int(row["event_count"]) == 3
              and abs(float(row["craving_avg"]) - 23/3) < 1e-3
              and abs(float(row["stress_avg"]) - 23/3) < 1e-3]
    dedup = {(r["run_id"], r["user_id"], r["window_start_ms"],r["window_end_ms"]) for r in final}
    report = {
        "run_id": args.run_id,
        "source_topic": args.topic,
        "source_changelog_updates": len(rows),
        "distinct_source_windows": len({(r["user_id"],r["window_start_ms"],r["window_end_ms"]) for r in rows}),
        "finalized_count_at_observed_watermark": len(final),
        "output_has_duplicate_window_ids": len(dedup) != len(final),
        "emitted_count_one_windows": sum(int(r["event_count"])==1 for r in final),
        "matched_expected_three_observation_window": len(count3),
        "remaining_pending_windows": finalizer.remaining(),
        "stats": finalizer.stats,
        "example_finalized_three_observation_window": count3[0] if count3 else None,
        "caveat": "Offline replay. This does not establish runtime watermark correctness, restart recovery, or cross-partition ordering.",
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    if not count3 or len(dedup) != len(final) or report["emitted_count_one_windows"]:
        raise SystemExit("FAIL: check finalizer metrics")
    print("PASS: offline CHANGES → latest-state → finalized-window validation")


if __name__ == "__main__":
    main()
