#!/usr/bin/env python3
"""Read-only verification for isolated semantic_events_p0_v2."""
import json
import sys
import time
import uuid
from collections import Counter

OUTPUT = 'semantic_events_p0_v2'


def main():
    from confluent_kafka import Consumer, TopicPartition
    if len(sys.argv) != 2 or not sys.argv[1].startswith('p0_live_'):
        raise SystemExit('Usage: python3 experiments/p0_check_runtime_output.py p0_live_XXXXXXXXXXXX')
    run_id = sys.argv[1]
    c = Consumer({'bootstrap.servers':'localhost:9092',
                  'group.id':'p0_runtime_verify_'+uuid.uuid4().hex[:8],
                  'enable.auto.commit':False,
                  'enable.auto.offset.store':False,
                  'auto.offset.reset':'earliest'})
    try:
        md = c.list_topics(timeout=10)
        if OUTPUT not in md.topics or md.topics[OUTPUT].error:
            raise RuntimeError('Isolated output topic is not available')
        offsets=[]
        for partition in md.topics[OUTPUT].partitions:
            low, high = c.get_watermark_offsets(TopicPartition(OUTPUT,partition), timeout=10,cached=False)
            offsets.append(TopicPartition(OUTPUT, partition, low))
        c.assign(offsets)
        deadline = time.monotonic()+12
        results=[]
        while time.monotonic()<deadline:
            msg = c.poll(0.3)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(str(msg.error()))
            if msg.value():
                row=json.loads(msg.value())
                if row.get('run_id')==run_id:
                    results.append(row)
        ids = [r['semantic_event_id'] for r in results]
        r1 = [r for r in results if r.get('rule_id')=='R1']
        valid = bool(results) and bool(r1) and len(ids)==len(set(ids)) \
                and all(x.get('_p0_isolated_pilot') is True and x.get('source_window_id') for x in results)
        summary={
            'run_id':run_id,
            'topic':OUTPUT,
            'semantic_events':len(results),
            'rule_counts':dict(Counter(x.get('rule_id') for x in results)),
            'unique_ids':len(set(ids)),
            'r1_events':len(r1),
            'has_source_window_id':all(bool(x.get('source_window_id')) for x in results),
            'pass':valid,
        }
        print(json.dumps(summary,indent=2))
        print('PASS isolated publication and rule lineage' if valid else 'FAIL isolated publication or lineage')
        return 0 if valid else 1
    finally:
        c.close()


if __name__=='__main__':
    raise SystemExit(main())
