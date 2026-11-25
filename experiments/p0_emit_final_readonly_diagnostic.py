#!/usr/bin/env python3
"""Read-only diagnostics for the EXISTING p0_emit_final_61f60daf probe.

Reads existing Kafka topics, query status and ksqlDB EXPLAIN/DESCRIBE EXTENDED.
Does not create, terminate or modify any query, topic, offset, or container.
Requires experiments/p0_emit_final_probe.py and p0_closed_run_audit.py.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys
import uuid

from confluent_kafka import Consumer, TopicPartition

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'experiments'))
from p0_closed_run_audit import parse_message
from p0_emit_final_probe import post_ksql


def collect_topic(consumer, topic, timeout_sec=20):
    meta = consumer.list_topics(topic, timeout=10)
    if topic not in meta.topics or meta.topics[topic].error:
        raise RuntimeError(f'Topic unavailable: {topic}')
    parts = sorted(meta.topics[topic].partitions)
    bounds = {}
    waiting = {}
    for p in parts:
        lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10, cached=False)
        bounds[str(p)] = {'low': lo, 'high': hi}
        if lo < hi:
            waiting[p] = [lo, hi]
    if not waiting:
        return bounds, []
    consumer.assign([TopicPartition(topic, p, lo) for p, (lo, _) in waiting.items()])
    import time
    deadline = time.monotonic() + timeout_sec
    rows = []
    while waiting and time.monotonic() < deadline:
        msg = consumer.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(f'Error reading {topic}: {msg.error()}')
        p = msg.partition()
        if p not in waiting:
            continue
        lo, hi = waiting[p]
        if msg.offset() < lo:
            continue
        if msg.offset() >= hi:
            waiting.pop(p)
            continue
        item = {'partition': p, 'offset': msg.offset(),
                'kafka_record_timestamp_ms': msg.timestamp()[1],
                'tombstone': msg.value() is None}
        if msg.value() is not None:
            try:
                item['value'] = parse_message(msg.key(), msg.value(), is_ksql=(topic != 'p0_ef_61f60daf_raw'))
            except Exception as exc:
                item['parse_error'] = repr(exc)
                item['key_bytes_preview'] = repr(msg.key())[:300]
                item['value_bytes_preview'] = repr(msg.value())[:300]
        rows.append(item)
        waiting[p][0] = msg.offset() + 1
        if waiting[p][0] >= hi:
            waiting.pop(p)
    consumer.unassign()
    if waiting:
        raise TimeoutError(f'{topic}: failed to read high offsets, remaining: {waiting}')
    rows.sort(key=lambda x: (x['partition'], x['offset']))
    return bounds, rows


def flatten_ksql_response(value):
    if not isinstance(value, (list, dict)):
        return str(value)
    # Keep all diagnostic data in JSON; pretty-print excerpts to stdout.
    return json.dumps(value, ensure_ascii=False, indent=2)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--manifest', default='runs/p0_emit_final_probe_61f60daf.json')
    ap.add_argument('--output', default='runs/p0_emit_final_readonly_61f60daf.json')
    ap.add_argument('--bootstrap', default='localhost:9092')
    ap.add_argument('--ksql-url', default='http://localhost:8088')
    ap.add_argument('--timeout', type=float, default=25.0)
    args = ap.parse_args()
    m = json.loads(Path(args.manifest).read_text())
    assert m.get('source_topic') == 'p0_ef_61f60daf_raw', 'Unexpected source topic: refusing to scan'
    assert m.get('run_id') == 'p0_emit_final_61f60daf', 'Unexpected test run: refusing to scan'
    by_alias = {q['alias']: q for q in m['queries']}
    assert set(by_alias) == {'c5', 'f5', 'f60'}, 'Unexpected query set'
    assert {by_alias[a]['topic'] for a in by_alias} == {
        'p0_ef_61f60daf_c5', 'p0_ef_61f60daf_f5', 'p0_ef_61f60daf_f60'
    }, 'Unexpected output topics'

    result = {'run_id':m['run_id'], 'base_time_ms':m['base_time_ms'],
              'target_window_start_ms':m['target_window_start_ms'],
              'target_window_end_ms':m['target_window_end_ms'],
              'readonly':True, 'topics':{}, 'queries':{}}

    consumer = Consumer({'bootstrap.servers':args.bootstrap,
                         'group.id':'p0_ef_readonly_'+uuid.uuid4().hex[:12],
                         'enable.auto.commit':False,
                         'auto.offset.reset':'earliest'})
    try:
        for alias, topic in [('raw',m['source_topic'])] + [(a,by_alias[a]['topic']) for a in ('c5','f5','f60')]:
            bounds, rows = collect_topic(consumer, topic, args.timeout)
            matches = [r for r in rows if r.get('value',{}).get('run_id') == m['run_id']]
            result['topics'][alias] = {'name':topic, 'bounds':bounds, 'all_rows':len(rows), 'matching_rows':matches}
            print(f'TOPIC {alias}: bounds={bounds}, visible_records={len(rows)}, run_records={len(matches)}', flush=True)
            if alias == 'raw':
                for row in matches:
                    item=row['value']
                    print(' RAW', 'offset=',row['offset'], 'step=',item.get('logical_step'),
                          'event_ts=',item.get('timestamp'),
                          'kafka_ts=',row.get('kafka_record_timestamp_ms'), flush=True)
            else:
                for row in matches:
                    item=row['value']
                    print(' OUT', alias, 'offset=',row['offset'], 'start=',item.get('window_start_ms'),
                          'end=',item.get('window_end_ms'), 'count=',item.get('event_count'),
                          'last_event_ts=',item.get('last_event_ts_ms'),
                          'kafka_ts=',row.get('kafka_record_timestamp_ms'), flush=True)
    finally:
        consumer.close()

    try:
        status = post_ksql(args.ksql_url, 'SHOW QUERIES;')
        states={q.get('id'):q for block in status for q in block.get('queries',[])}
    except Exception as exc:
        states={}
        result['show_queries_error']=repr(exc)

    for alias in ('c5','f5','f60'):
        spec=by_alias[alias]
        entry={'query_id':spec['query_id'], 'query_status':states.get(spec['query_id'])}
        for cmd, sql in [('explain',f'EXPLAIN {spec["query_id"]};'),
                         ('describe_extended',f'DESCRIBE EXTENDED {spec["table"]};')]:
            try:
                body=post_ksql(args.ksql_url,sql)
                entry[cmd]={'data':body}
                formatted=flatten_ksql_response(body)
                # Extract only the lines that are useful at the terminal;
                # the full original plan/metrics remain in the JSON report.
                relevant=[line.strip() for line in formatted.splitlines()
                          if re.search(r'suppress|repartition|processed|lag|topic|consumer|error|task|window|final|fetch|input|record', line, re.I)]
                print(f'{alias} {cmd.upper()} lines={len(formatted.splitlines())}',flush=True)
                for line in relevant[:22]:
                    print(' ',line[:220],flush=True)
            except Exception as exc:
                entry[cmd]={'error':repr(exc)}
                print(f'{alias} {cmd.upper()} ERROR {exc!r}',flush=True)
        result['queries'][alias]=entry

    dest=Path(args.output)
    dest.parent.mkdir(parents=True,exist_ok=True)
    dest.write_text(json.dumps(result,ensure_ascii=False,indent=2,default=str)+'\n')
    print('REPORT:', dest,flush=True)
    print('READ_ONLY: no Kafka messages published, no query objects modified.', flush=True)
    return 0

if __name__=='__main__':
    raise SystemExit(main())
