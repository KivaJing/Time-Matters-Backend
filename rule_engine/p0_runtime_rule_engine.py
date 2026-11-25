#!/usr/bin/env python3
"""P0-T01 isolated runtime integration pilot (NOT production).

Consumes ONLY risk_windows_p0_changes_min1 from current end offsets, accepts
ONLY p0_live_* runs, and publishes ONLY semantic_events_p0_v2 when explicitly
passed --publish. Uses real rules.py, with finalized CHANGES snapshots.

This is a *non-durable* research experiment: in-memory watermark, history and
finalized IDs are lost on restart; cross-partition delayed updates may be
incorrectly finalized. Never connect to production semantic_events topic.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'rule_engine'))

from state_store import StateStore
from rules import evaluate_rules
from window_finalizer import WindowFinalizer

INPUT = 'risk_windows_p0_changes_min1'
OUTPUT = 'semantic_events_p0_v2'
RUN_PREFIX = 'p0_live_'


def as_dict(raw):
    return {str(k).lower(): v for k, v in raw.items()} if isinstance(raw, dict) else {}


def parse_key(blob):
    if not blob:
        return {}
    blob = blob.split(b'\x00', 1)[0]
    end = blob.rfind(b'}')
    if end >= 0:
        blob = blob[:end + 1]
    try:
        return as_dict(json.loads(blob.decode('utf-8')))
    except (UnicodeDecodeError, ValueError):
        return {}


def parse_change(key_bytes, value_bytes):
    if value_bytes is None:
        return None
    row = as_dict(json.loads(value_bytes.decode('utf-8')))
    row.update(parse_key(key_bytes))
    required = ('run_id','user_id','window_start_ms','window_end_ms','event_count',
                'last_event_ts_ms','craving_avg','stress_avg','motivation_avg',
                'self_efficacy_avg','latest_receptivity')
    missing = [k for k in required if row.get(k) is None]
    if missing:
        raise ValueError(f'Invalid changelog row, missing: {missing}')
    return row


def semantic_id(row, result):
    """Stable identifier for downstream at-least-once deduplication."""
    signature = '|'.join(map(str, (
        'p0-runtime-v2', row['run_id'], row['user_id'],
        row['window_start_ms'], row['window_end_ms'], result['rule_id'],
    )))
    return str(uuid.uuid5(uuid.NAMESPACE_URL, signature))


def build_semantic(row, result, now_ms):
    return {
        'semantic_event_id': semantic_id(row, result),
        'run_id': row['run_id'], 'user_id': row['user_id'],
        'source_window_id': row['source_window_id'],
        'source_window_start_ms': row['window_start_ms'],
        'source_window_end_ms': row['window_end_ms'],
        'source_last_sent_at_ms': row.get('last_sent_at_ms'),
        'source_last_event_ts_ms': row.get('last_event_ts_ms'),
        'source_ksql_emit_ts_ms': row.get('ksql_emit_ts_ms'),
        'source_latest_scenario': row.get('latest_scenario'),
        'source_window_finalized_at_ms': row.get('finalized_at_ms'),
        'semantic_type': result['semantic_type'],
        'severity': result['severity'],
        'rule_id': result['rule_id'],
        'engine_ts_ms': now_ms,
        'explanation': result.get('explanation', ''),
        'routing_hint': result.get('routing_hint', 'rule_based'),
        'fast_llm_candidate': result.get('fast_llm_candidate', False),
        'all_candidates': result.get('all_candidates', []),
        'evidence': {
            field: row.get(field) for field in (
                'event_count','craving_avg','stress_avg','motivation_avg',
                'self_efficacy_avg','motivation_min','self_efficacy_min',
                'craving_max','stress_max','latest_receptivity','ksql_latency_ms'
            )
        },
        '_p0_isolated_pilot': True,
    }


class Pipeline:
    def __init__(self, config, grace_ms=5000, holdback_ms=1500, min_events=2):
        self.config = config
        self.finalizer = WindowFinalizer(grace_ms=grace_ms,
                                         holdback_ms=holdback_ms,
                                         min_event_count=min_events)
        self.states = {}
        self.last_start = {}
        self.metrics = Counter()
        self.emitted_ids = set()
        self.last_results = []

    def on_change(self, row, now_ms):
        if not str(row['run_id']).startswith(RUN_PREFIX):
            self.metrics['ignored_other_run'] += 1
            return
        self.metrics['accepted_changes'] += 1
        self.finalizer.ingest(row, now_ms)

    def release(self, now_ms):
        events = []
        for row in self.finalizer.release(now_ms):
            group = (str(row['run_id']), str(row['user_id']))
            start = int(row['window_start_ms'])
            if start <= self.last_start.get(group, -1):
                self.metrics['event_time_order_failure'] += 1
                raise RuntimeError(f'Event-time order violation: {group}, window={start}; STOP pilot')
            self.last_start[group] = start
            if group not in self.states:
                self.states[group] = StateStore(self.config)
            result = evaluate_rules(row, self.config, self.states[group])
            self.metrics['evaluated_windows'] += 1
            if result is None:
                self.metrics['no_rule_match'] += 1
                continue
            out = build_semantic(row, result, now_ms)
            if out['semantic_event_id'] in self.emitted_ids:
                raise RuntimeError('Duplicate semantic event ID within same run')
            self.emitted_ids.add(out['semantic_event_id'])
            self.metrics[f'rule_{out["rule_id"]}'] += 1
            self.last_results.append({
                'run_id': out['run_id'], 'user_id': out['user_id'],
                'window_start_ms': out['source_window_start_ms'],
                'event_count': row['event_count'], 'rule_id': out['rule_id'],
                'semantic_event_id': out['semantic_event_id'],
            })
            events.append(out)
        return events


def ensure_isolated_topic(bootstrap):
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient({'bootstrap.servers': bootstrap})
    metadata = admin.list_topics(timeout=10)
    if OUTPUT not in metadata.topics:
        futures = admin.create_topics([NewTopic(OUTPUT, num_partitions=3, replication_factor=1)])
        futures[OUTPUT].result(timeout=20)
        print(f'Created isolated topic {OUTPUT}', flush=True)
    elif metadata.topics[OUTPUT].error is not None:
        raise RuntimeError(f'Cannot access {OUTPUT}: {metadata.topics[OUTPUT].error}')
    # No production topic is created, deleted, or modified.


def snapshot_end_offsets(consumer):
    from confluent_kafka import TopicPartition
    md = consumer.list_topics(timeout=10)
    if INPUT not in md.topics or md.topics[INPUT].error:
        raise RuntimeError(f'Missing isolated input topic: {INPUT}')
    offsets=[]
    for partition in sorted(md.topics[INPUT].partitions):
        low, high = consumer.get_watermark_offsets(
            TopicPartition(INPUT, partition), timeout=10, cached=False)
        offsets.append(TopicPartition(INPUT, partition, high))
    return offsets


def run(args):
    from confluent_kafka import Consumer, Producer
    if not args.publish:
        raise RuntimeError('Specify --publish to enable output to isolated P0 topic')
    if args.runtime_sec < 50:
        raise ValueError('Allow at least 50s to accommodate the 40s source probe')
    ensure_isolated_topic(args.bootstrap)
    config = json.loads((ROOT/'rule_engine'/'config.json').read_text(encoding='utf-8'))
    pipeline = Pipeline(config, grace_ms=args.grace_ms,
                        holdback_ms=args.holdback_ms, min_events=args.min_events)
    consumer = Consumer({
        'bootstrap.servers': args.bootstrap,
        'group.id': 'p0_runtime_' + uuid.uuid4().hex[:12],
        'enable.auto.commit': False,
        'enable.auto.offset.store': False,
        'auto.offset.reset': 'latest',
    })
    producer = Producer({'bootstrap.servers': args.bootstrap, 'acks': 'all',
                         'enable.idempotence': True})
    report = {'source_topic':INPUT,'output_topic':OUTPUT,'runtime_sec':args.runtime_sec,
              'publish_enabled':True,'safety':'isolated test only; no restart recovery'}
    delivered = []

    def callback(err, msg):
        if err:
            delivered.append(str(err))
    try:
        consumer.assign(snapshot_end_offsets(consumer))
        print('READY: isolated P0 rule engine reads new CHANGES and writes ONLY semantic_events_p0_v2', flush=True)
        print('Start existing experiments/p0_live_pipeline_probe.py in SECOND TERMINAL now.', flush=True)
        end = time.monotonic() + args.runtime_sec
        next_report = time.monotonic() + 15
        while time.monotonic() < end:
            message = consumer.poll(0.2)
            if message is not None:
                if message.error():
                    raise RuntimeError(f'Kafka read failed: {message.error()}')
                row = parse_change(message.key(), message.value())
                if row:
                    pipeline.on_change(row, time.time_ns()//1_000_000)
            to_send = pipeline.release(time.time_ns()//1_000_000)
            for output in to_send:
                producer.produce(OUTPUT, key=output['user_id'].encode(),
                                 value=json.dumps(output, ensure_ascii=False).encode(),
                                 on_delivery=callback)
                print(f'P0_EMIT run={output["run_id"]} rule={output["rule_id"]} '
                      f'window={output["source_window_start_ms"]} '
                      f'id={output["semantic_event_id"]}', flush=True)
                pipeline.metrics['semantic_published_attempts'] += 1
            producer.poll(0)
            if time.monotonic() >= next_report:
                producer.flush(10)
                if delivered:
                    raise RuntimeError(f'Kafka delivery failure: {delivered}')
                print('P0_STATS', json.dumps(dict(pipeline.metrics)),flush=True)
                next_report = time.monotonic() + 15
        outstanding = producer.flush(15)
        if outstanding or delivered:
            raise RuntimeError(f'Failed to deliver all outputs: outstanding={outstanding}, errors={delivered}')
        report['counts'] = dict(pipeline.metrics)
        report['finalizer_stats'] = dict(pipeline.finalizer.stats)
        report['pending_windows'] = pipeline.finalizer.remaining()
        report['semantic_results'] = pipeline.last_results
        report['warning'] = ('Exactly-once, recovered state, authoritative source watermark, '
                             'event-time order under disorder, and end-of-run flushing NOT established.')
        outdir = ROOT/'runs'
        outdir.mkdir(exist_ok=True)
        report_path = outdir / ('p0_runtime_report_' + str(time.time_ns()//1_000_000) + '.json')
        report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding='utf-8')
        print('FINAL_SUMMARY', json.dumps({k:v for k,v in report.items() if k != 'semantic_results'}), flush=True)
        print('Saved:',report_path,flush=True)
        return 0
    finally:
        consumer.close()
        producer.flush(10)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bootstrap', default='localhost:9092')
    p.add_argument('--publish', action='store_true', help='Required. Publishes ONLY to semantic_events_p0_v2.')
    p.add_argument('--runtime-sec', type=float, default=100)
    p.add_argument('--grace-ms', type=int, default=5000)
    p.add_argument('--holdback-ms', type=int, default=1500)
    p.add_argument('--min-events', type=int, default=2)
    args=p.parse_args()
    if args.grace_ms < 0 or args.holdback_ms < 0 or args.min_events < 1:
        p.error('Invalid finalizer settings')
    return run(args)


if __name__ == '__main__':
    raise SystemExit(main())
