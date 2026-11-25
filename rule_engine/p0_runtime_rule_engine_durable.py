#!/usr/bin/env python3
"""P0 *isolated* checkpointed consumer+publisher, based on runtime pilot.

Guarantee model:
- Kafka producer acks=all and idempotent within a producer session.
- Checkpoint (state + input offsets) persisted AFTER producer delivery ACKs.
- On crash, uncheckpointed offsets replay; duplicates can occur, with stable
  semantic_event_id.  This is AT-LEAST-ONCE; downstream must deduplicate.
- It DOES NOT prove authoritative watermark, cross-partition temporal order,
  or event-time lateness correctness.  These remain open P0 correctness gates.

Allowed topics are hardcoded P0 test topics. Does not modify Docker/services.
"""
from __future__ import annotations
import argparse
import json
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'rule_engine'))
from p0_runtime_rule_engine import Pipeline, parse_change
from p0_durable_state import CheckpointDB, pack, unpack

INPUT = 'risk_windows_p0_changes_min1'
OUTPUT = 'semantic_events_p0_durable_v3'
IDENTITY = {'input':INPUT, 'output':OUTPUT, 'run_prefix':'p0_live_'}


def ensure_topic(bootstrap):
    from confluent_kafka.admin import AdminClient, NewTopic
    a = AdminClient({'bootstrap.servers':bootstrap})
    metadata = a.list_topics(timeout=15)
    if OUTPUT not in metadata.topics:
        a.create_topics([NewTopic(OUTPUT, num_partitions=3, replication_factor=1)])[OUTPUT].result(timeout=20)
    elif metadata.topics[OUTPUT].error:
        raise RuntimeError(f'Test output topic is unavailable: {metadata.topics[OUTPUT].error}')


def initial_offsets(c):
    from confluent_kafka import TopicPartition
    md = c.list_topics(INPUT, timeout=10)
    if INPUT not in md.topics or md.topics[INPUT].error:
        raise RuntimeError('Missing isolated source topic')
    return {str(p): c.get_watermark_offsets(TopicPartition(INPUT,p), timeout=10, cached=False)[1]
            for p in md.topics[INPUT].partitions}


def run(args):
    from confluent_kafka import Consumer, Producer, TopicPartition
    cfg = json.loads((ROOT/'rule_engine'/'config.json').read_text(encoding='utf-8'))
    pipe = Pipeline(cfg, grace_ms=args.grace_ms,
                    holdback_ms=args.holdback_ms, min_events=args.min_events)
    db = CheckpointDB(args.state_db)
    c = Consumer({'bootstrap.servers':args.bootstrap,
                  'group.id':'p0_durable_'+uuid.uuid4().hex[:8],
                  'enable.auto.commit':False,
                  'enable.auto.offset.store':False,
                  'auto.offset.reset':'earliest'})
    p = Producer({'bootstrap.servers':args.bootstrap,'acks':'all',
                  'enable.idempotence':True})
    try:
        ensure_topic(args.bootstrap)
        data = db.read()
        if data:
            if data.get('identity') != IDENTITY:
                raise RuntimeError('Checkpoint belongs to a different topic/config identity')
            offsets = unpack(data, pipe)
            print('RESTORED durable checkpoint offsets=',offsets,
                  'pending=',pipe.finalizer.remaining(), flush=True)
        else:
            offsets = initial_offsets(c)
            db.save(pack(pipe, offsets, IDENTITY))
            print('NEW checkpoint at current end offsets=',offsets, flush=True)
        c.assign([TopicPartition(INPUT,int(part),int(off)) for part,off in sorted(offsets.items())])
        print('READY: P0 durable test ONLY. Writes to '+OUTPUT, flush=True)
        errors = []
        def on_delivery(err,msg):
            if err:
                errors.append(str(err))
        end = time.monotonic()+args.runtime_sec
        while time.monotonic() < end:
            msg = c.poll(0.2)
            changed = False
            if msg is not None:
                if msg.error():
                    raise RuntimeError(f'Kafka read: {msg.error()}')
                row = parse_change(msg.key(),msg.value())
                if row is not None:
                    pipe.on_change(row,time.time_ns()//1_000_000)
                offsets[str(msg.partition())] = msg.offset()+1
                changed = True
            out = pipe.release(time.time_ns()//1_000_000)
            for item in out:
                p.produce(OUTPUT,key=item['user_id'].encode(),
                          value=json.dumps(item,ensure_ascii=False).encode(),
                          on_delivery=on_delivery)
                pipe.metrics['semantic_published_attempts'] += 1
                print('P0_DURABLE_EMIT',item['run_id'],item['rule_id'],item['semantic_event_id'], flush=True)
            if out:
                changed = True
            if changed:
                remaining=p.flush(15)
                if remaining or errors:
                    raise RuntimeError(f'Kafka producer delivery failed: remaining={remaining}, errors={errors}')
                db.save(pack(pipe,offsets,IDENTITY))
            else:
                p.poll(0)
        print('FINAL_SUMMARY',json.dumps({
            'offsets':offsets,'metrics':dict(pipe.metrics),
            'pending':pipe.finalizer.remaining(),
            'finalizer_stats':pipe.finalizer.stats,
            'checkpoint':args.state_db,
            'guarantee':'AT_LEAST_ONCE; stable IDs, not exactly-once',
            'watermark':'NOT_AUTHORITATIVE; live P0 pilot only'
        }),flush=True)
    finally:
        c.close(); p.flush(10); db.close()


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--runtime-sec',type=float,default=90)
    ap.add_argument('--state-db',default='runs/p0_durable_state_v3.sqlite')
    ap.add_argument('--grace-ms',type=int,default=5000)
    ap.add_argument('--holdback-ms',type=int,default=1500)
    ap.add_argument('--min-events',type=int,default=2)
    args=ap.parse_args()
    if args.runtime_sec<1 or args.grace_ms<0 or args.holdback_ms<0 or args.min_events<1:
        ap.error('Invalid test parameters')
    run(args)

if __name__=='__main__':main()
