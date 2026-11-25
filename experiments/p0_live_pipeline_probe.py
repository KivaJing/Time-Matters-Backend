#!/usr/bin/env python3
"""Isolated live P0-T01 Kafka/ksqlDB/semantic shadow test.

Writes exactly four deterministic records to raw_state_events_p0, never the
main raw_state_events topic. Reads risk_windows_p0_changes_min1 without any
Kafka offset commits or semantic/intervention publishing. This is a validation
probe, NOT a deployable rule engine, durable watermark, or latency benchmark.

Requires existing rule_engine/window_finalizer.py and
rule_engine/p0_temporal_evaluator.py from the prior two P0 kits.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "rule_engine"))

from window_finalizer import WindowFinalizer
from p0_temporal_evaluator import TemporalRuleEvaluator

RAW_TOPIC = "raw_state_events_p0"
AGG_TOPIC = "risk_windows_p0_changes_min1"
SCHEDULE_S = (0.0, 10.0, 20.0, 40.0)
VALUES = ((5, 5, 5, 5), (9, 9, 2, 2), (9, 9, 2, 2), (2, 2, 8, 8))


def lower_keys(value: Any) -> dict:
    if not isinstance(value, dict):
        return {}
    return {str(k).lower(): v for k, v in value.items()}


def parse_ksql_key(data: bytes | None) -> dict:
    if not data:
        return {}
    raw = data.split(b"\x00", 1)[0]
    end = raw.rfind(b"}")
    if end != -1:
        raw = raw[: end + 1]
    try:
        return lower_keys(json.loads(raw.decode("utf-8")))
    except (UnicodeDecodeError, ValueError):
        return {}


def parse_changelog(key_bytes: bytes | None, value_bytes: bytes | None) -> dict | None:
    if value_bytes is None:
        return None
    value = lower_keys(json.loads(value_bytes.decode("utf-8")))
    value.update(parse_ksql_key(key_bytes))
    required = (
        "run_id", "user_id", "window_start_ms", "window_end_ms",
        "event_count", "last_event_ts_ms", "craving_avg", "stress_avg",
        "motivation_avg", "self_efficacy_avg", "latest_receptivity",
    )
    missing = [k for k in required if value.get(k) is None]
    if missing:
        raise ValueError(f"Missing fields from CHANGES row: {missing}")
    return value


def make_raw(run_id: str, user_id: str, step: int, ts_ms: int) -> dict:
    craving, stress, motivation, efficacy = VALUES[step]
    return {
        "event_id": str(uuid.uuid4()),
        "run_id": run_id,
        "user_id": user_id,
        "timestamp": ts_ms,
        "event_type": "ema_state",
        "logical_step": step,
        "logical_minutes_per_step": 5.0,
        "craving": craving,
        "stress": stress,
        "motivation": motivation,
        "self_efficacy": efficacy,
        "strategy_use": 2,
        "receptivity": 1,
        "is_moving": 0,
        "in_meeting": 0,
        "location_type": "p0_live_probe",
        "scenario": "p0_live_window_probe",
        "sent_at_ms": ts_ms,
    }


def check_topic(c, topic: str):
    from confluent_kafka import TopicPartition

    metadata = c.list_topics(timeout=10)
    if topic not in metadata.topics or metadata.topics[topic].error:
        raise RuntimeError(f"Required isolated topic not available: {topic}")
    result = []
    for partition in sorted(metadata.topics[topic].partitions):
        tp = TopicPartition(topic, partition)
        low, high = c.get_watermark_offsets(tp, timeout=10, cached=False)
        result.append(TopicPartition(topic, partition, high))
    return result


def run_probe(args):
    from confluent_kafka import Consumer, Producer

    if args.raw_topic != RAW_TOPIC or args.changes_topic != AGG_TOPIC:
        raise ValueError("SAFETY: only P0 isolated topics are supported")

    with (ROOT / "rule_engine" / "config.json").open(encoding="utf-8") as f:
        config = json.load(f)

    run_id = "p0_live_" + uuid.uuid4().hex[:12]
    user_id = "p0_user_" + uuid.uuid4().hex[:12]
    c = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": "p0_live_readonly_" + uuid.uuid4().hex[:12],
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "latest",
    })
    p = Producer({"bootstrap.servers": args.bootstrap, "acks": "all", "linger.ms": 0})
    finalizer = WindowFinalizer(
        grace_ms=args.grace_ms,
        min_event_count=args.min_events,
        holdback_ms=args.holdback_ms,
    )
    evaluator = TemporalRuleEvaluator(config, min_event_count=args.min_events)
    summary = {
        "run_id": run_id,
        "user_id": user_id,
        "raw_topic": args.raw_topic,
        "changes_topic": args.changes_topic,
        "sent_raw": 0,
        "received_changelog": 0,
        "finalized_windows": 0,
        "rule_results": [],
        "failed_rows": [],
        "config": {"grace_ms": args.grace_ms, "holdback_ms": args.holdback_ms,
                   "min_event_count": args.min_events},
        "note": (
            "Live isolated source→ksqlDB→Python finalizer→real rules test. "
            "Not restart-safe, not a partition-aware source watermark, "
            "not a production intervention or latency measurement."
        ),
    }
    start = time.monotonic()
    end_time = start + args.max_runtime_sec
    last_send_at = None
    send_index = 0
    received_target = False
    delivery_errors = []

    def delivery_callback(err, msg):
        if err:
            delivery_errors.append(str(err))

    try:
        # Manual assignment at captured end offsets excludes all older test runs.
        # Both topic existence and output partitions are checked before writing.
        check_topic(c, args.raw_topic)
        positions = check_topic(c, args.changes_topic)
        c.assign(positions)
        print(f"P0 live probe run_id={run_id} user_id={user_id}", flush=True)
        print("Read-only on CHANGES; writes ONLY to raw_state_events_p0", flush=True)
        while time.monotonic() < end_time:
            elapsed = time.monotonic() - start
            if send_index < len(SCHEDULE_S) and elapsed >= SCHEDULE_S[send_index]:
                ts = time.time_ns() // 1_000_000
                raw = make_raw(run_id, user_id, send_index, ts)
                p.produce(args.raw_topic, key=user_id.encode("utf-8"),
                          value=json.dumps(raw).encode("utf-8"),
                          on_delivery=delivery_callback)
                unflushed = p.flush(8)
                if unflushed or delivery_errors:
                    raise RuntimeError(f"Producer delivery failed: {delivery_errors}, pending={unflushed}")
                summary["sent_raw"] += 1
                last_send_at = time.monotonic()
                print(f"sent step={send_index} ts={ts}", flush=True)
                send_index += 1

            msg = c.poll(0.15)
            if msg is not None:
                if msg.error():
                    raise RuntimeError(f"Kafka read error: {msg.error()}")
                row = parse_changelog(msg.key(), msg.value())
                if row and str(row["run_id"]) == run_id and str(row["user_id"]) == user_id:
                    summary["received_changelog"] += 1
                    finalizer.ingest(row, now_ms=time.time_ns() // 1_000_000)

            for row in finalizer.release(now_ms=time.time_ns() // 1_000_000):
                result = evaluator.accept_finalized(row)
                summary["finalized_windows"] += 1
                summary["rule_results"].append(result)
                if result["event_count"] == 3 and abs(result["craving_avg"] - (23/3)) < 0.05 \
                        and result["dominant_rule"] == "R1":
                    received_target = True
                print("finalized:", row["window_start_ms"], "count=", row["event_count"],
                      "rule=", result["dominant_rule"], flush=True)

            if send_index == len(SCHEDULE_S) and received_target and last_send_at is not None \
                    and time.monotonic() - last_send_at > args.settle_sec:
                break

        summary["pending_windows"] = finalizer.remaining()
        summary["stats"] = finalizer.stats
        summary["target_window_seen"] = received_target
        summary["r1_dominant_windows"] = sum(
            x["dominant_rule"] == "R1" for x in summary["rule_results"]
        )
        summary["duplicate_final_windows"] = len({
            (x["run_id"], x["user_id"], x["window_start_ms"], x["window_end_ms"])
            for x in summary["rule_results"]
        }) != len(summary["rule_results"])
        summary["count_1_final_windows"] = sum(
            x["event_count"] == 1 for x in summary["rule_results"]
        )
        summary["pass"] = (
            summary["sent_raw"] == 4 and summary["received_changelog"] > 0
            and received_target and not summary["duplicate_final_windows"]
            and summary["count_1_final_windows"] == 0
        )
        report_dir = ROOT / "runs"
        report_dir.mkdir(exist_ok=True)
        path = report_dir / f"p0_live_report_{run_id}.json"
        path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        print(json.dumps({k: v for k, v in summary.items() if k != "rule_results"},
                         ensure_ascii=False, indent=2))
        print("Full report:", path)
        if not summary["pass"]:
            print("FAIL: isolated live pipeline did not finalize the target R1 window")
            return 1
        print("PASS: isolated live Kafka→ksqlDB CHANGES→finalizer→evaluate_rules()")
        return 0
    finally:
        c.close()
        p.flush(8)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--raw-topic", default=RAW_TOPIC)
    parser.add_argument("--changes-topic", default=AGG_TOPIC)
    parser.add_argument("--grace-ms", type=int, default=5000)
    parser.add_argument("--min-events", type=int, default=2)
    parser.add_argument("--holdback-ms", type=int, default=1500)
    parser.add_argument("--settle-sec", type=float, default=4.0)
    parser.add_argument("--max-runtime-sec", type=float, default=75.0)
    args = parser.parse_args()
    if args.grace_ms < 0 or args.min_events < 1 or args.holdback_ms < 0:
        parser.error("grace_ms, holdback_ms must be nonnegative; min_events >= 1")
    if args.max_runtime_sec <= SCHEDULE_S[-1] + args.settle_sec:
        parser.error("max-runtime-sec must exceed last record time + settle-sec")
    return run_probe(args)


if __name__ == "__main__":
    sys.exit(main())
