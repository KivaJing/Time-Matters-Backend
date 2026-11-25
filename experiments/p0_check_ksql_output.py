#!/usr/bin/env python3
"""Read the three isolated output topics and check final vs partial windows."""
import argparse
import json
import math
import os
import time
import uuid
from collections import Counter

TOPICS = [
    'risk_windows_p0_changes_min1',
    'risk_windows_p0_final_min1',
    'risk_windows_p0_final_min2',
]


def norm(obj):
    return {str(k).lower(): v for k, v in obj.items()} if isinstance(obj, dict) else {}


def parse_key(key):
    if not key:
        return {}
    # Mirror the existing rule_engine key parser: ksqlDB windowed JSON keys
    # can have trailing NUL / extra window-key framing bytes.
    key = key.split(b"\x00", 1)[0]
    end = key.rfind(b"}")
    if end >= 0:
        key = key[:end + 1]
    try:
        return norm(json.loads(key.decode('utf-8')))
    except (ValueError, UnicodeDecodeError):
        return {}


def grab(topic, bootstrap, run_id, seconds):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({'bootstrap.servers': bootstrap,
                  'group.id': f'p0_audit_{uuid.uuid4().hex[:12]}',
                  'auto.offset.reset': 'earliest',
                  'enable.auto.commit': False})
    try:
        md = c.list_topics(topic, timeout=10)
        if topic not in md.topics or md.topics[topic].error:
            raise RuntimeError(f'Topic missing/unavailable: {topic}')
        parts = [TopicPartition(topic, p, 0) for p in md.topics[topic].partitions]
        c.assign(parts)
        records = []
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            msg = c.poll(0.2)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            if msg.value() is None:
                continue
            try:
                val = norm(json.loads(msg.value().decode('utf-8')))
                val.update(parse_key(msg.key()))
            except (ValueError, UnicodeDecodeError):
                continue
            if str(val.get('run_id', '')) == run_id:
                records.append(val)
        return records
    finally:
        c.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument('run_id', help='run_id printed by p0_send_test_events.py')
    p.add_argument('--bootstrap', default=os.getenv('BOOTSTRAP_SERVERS','localhost:9092'))
    p.add_argument('--seconds-per-topic', type=float, default=4.0)
    args = p.parse_args()
    try:
        import confluent_kafka  # noqa
    except ImportError:
        raise SystemExit('Missing confluent_kafka; run in the same Python environment as event_generator')

    outcomes = {}
    for topic in TOPICS:
        rows = grab(topic,args.bootstrap,args.run_id,args.seconds_per_topic)
        key = lambda r: (str(r.get('user_id')),r.get('window_start_ms'),r.get('window_end_ms'))
        counts = Counter(key(r) for r in rows)
        threes = [r for r in rows if int(r.get('event_count') or 0)==3
                  and math.isclose(float(r.get('craving_avg') or 0),23/3,abs_tol=.015)
                  and math.isclose(float(r.get('stress_avg') or 0),23/3,abs_tol=.015)]
        single_high = [r for r in rows if int(r.get('event_count') or 0)==1 and float(r.get('craving_avg') or 0)>=7]
        outcomes[topic] = {
            'records_for_run':len(rows),
            'distinct_window_ids':len(counts),
            'duplicate_window_ids':sum(n>1 for n in counts.values()),
            'count_1_high_risk_partial_windows':len(single_high),
            'expected_count_3_windows':len(threes),
            'max_event_count': max([int(r.get('event_count') or 0) for r in rows],default=0),
            'example_count_3':threes[0] if threes else None,
        }
    for k,v in outcomes.items():
        print('\n',k,':',json.dumps(v,indent=2))
    final2=outcomes[TOPICS[2]]
    if final2['records_for_run']==0:
        raise SystemExit('FAIL: no EMIT FINAL result; check query, stream-time advance, grace and topic')
    if final2['expected_count_3_windows']==0:
        raise SystemExit('FAIL: did not observe final 3-observation mean (7.67,7.67,3,3)')
    if final2['duplicate_window_ids']!=0:
        raise SystemExit('FAIL: final output contains multiple records for same logical window')
    if final2['count_1_high_risk_partial_windows']!=0:
        raise SystemExit('FAIL: final_min2 included 1-observation windows')
    print('\nPASS: isolated EMIT FINAL / min_events=2 test passed.')
    print('Note: this does NOT establish runtime out-of-order correctness or finalization latency.')

if __name__ == '__main__':
    main()
