#!/usr/bin/env python3
"""Read-only P0 durable Kafka output audit for one run_id."""
import argparse
import json
import time
from collections import Counter
from confluent_kafka import Consumer, TopicPartition

TOPIC='semantic_events_p0_durable_v3'

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('run_id', help='Exact p0_live_* run ID')
    ap.add_argument('--bootstrap', default='localhost:9092')
    args=ap.parse_args()
    c=Consumer({'bootstrap.servers':args.bootstrap,
                'group.id':'p0_durable_audit_'+str(time.time_ns()),
                'enable.auto.commit':False,
                'auto.offset.reset':'earliest'})
    try:
        md=c.list_topics(TOPIC,timeout=10)
        if TOPIC not in md.topics or md.topics[TOPIC].error:
            raise RuntimeError('Missing test output topic: '+TOPIC)
        ends={};parts=[]
        for p in md.topics[TOPIC].partitions:
            low,high=c.get_watermark_offsets(TopicPartition(TOPIC,p),timeout=10,cached=False)
            parts.append(TopicPartition(TOPIC,p,low));ends[p]=high
        c.assign(parts)
        read={tp.partition:tp.offset for tp in parts}
        rows=[]
        deadline=time.monotonic()+20
        while time.monotonic()<deadline and any(read[p]<ends[p] for p in ends):
            msg=c.poll(0.5)
            if msg is None:continue
            if msg.error():raise RuntimeError(str(msg.error()))
            read[msg.partition()]=max(read[msg.partition()],msg.offset()+1)
            if msg.value():
                row=json.loads(msg.value().decode())
                if row.get('run_id')==args.run_id: rows.append(row)
        ids=[r.get('semantic_event_id') for r in rows]
        duplicates={k:v for k,v in Counter(ids).items() if v>1}
        result={'run_id':args.run_id,'topic':TOPIC,'records':len(rows),
                'unique_semantic_ids':len(set(ids)),
                'duplicate_IDs':duplicates,
                'rule_counts':dict(Counter(r.get('rule_id') for r in rows)),
                'lineage_missing':sum(1 for r in rows if not r.get('source_window_id')),
                'fully_scanned':all(read[p]>=ends[p] for p in ends),
                'interpretation':'IDs are stable; duplicates may occur under at-least-once crash recovery. They must be de-duplicated downstream.'}
        print(json.dumps(result,indent=2,ensure_ascii=False))
        if not result['fully_scanned']:
            raise RuntimeError('Kafka scan incomplete; increase timeout')
    finally:c.close()

if __name__=='__main__':main()
