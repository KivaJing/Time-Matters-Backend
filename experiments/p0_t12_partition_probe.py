#!/usr/bin/env python3
"""T12-A isolated P0 partition-boundary producer. Explicit --execute required.

Modes:
  separate-runs: 3 independently sealed runs, each with one user assigned to one
                 of three *source* partitions. All raw events are produced BEFORE
                 any seal, so every seal captures identical whole-topic bounds.
  split-user:    1 sealed run/user deliberately split across three source partitions;
                 current archive audit MUST reject this unsafe source layout.

This intentionally tests CURRENT guarantees. It does not extend multi-user marker
support, enforce cross-partition event-time ordering, or make an online watermark.
"""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import sys
import time
import uuid

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
from p0_run_completion_protocol import (
    RAW_TOPIC,MARKER_TOPIC,build_marker,canonical,checked_produce,
    ensure_marker_topic,record_proof,source_offsets)


def make_event(run_id,user_id,i,base):
    cr,stress,mot,se=[(5,5,5,5),(8,8,3,3),(9,9,2,2),(8,8,2,2)][i%4]
    return dict(run_id=run_id,user_id=user_id,event_id=f'{run_id}_{i:03d}',
        timestamp=base+i*5000,sent_at_ms=time.time_ns()//1_000_000,
        event_type='ema_state',logical_step=i,logical_minutes_per_step=5.0,
        craving=cr,stress=stress,motivation=mot,self_efficacy=se,
        strategy_use=3,receptivity=1,is_moving=0,in_meeting=0,
        location_type='p0_t12_partition_probe',scenario='p0_t12_cross_partition')


def produce_ack(producer,partition,key,value):
    # Explicit source partition assignment is essential: a user key alone
    # hashes to one partition and would NOT test multi-partition source behavior.
    success=[]
    errors=[]
    def callback(err,msg):
        if err:
            errors.append(str(err))
        else:
            success.append((msg.partition(),msg.offset(),msg.topic()))
    producer.produce(RAW_TOPIC,partition=partition,key=key,value=value,
                     on_delivery=callback)
    remaining=producer.flush(20)
    if remaining or errors or len(success)!=1 or success[0][2]!=RAW_TOPIC or success[0][0]!=partition:
        raise RuntimeError(f'RAW_ACK_FAILED partition={partition}: remaining={remaining} errors={errors} success={success}')
    return success[0][0],success[0][1]


def validate_partition_count(bootstrap):
    from confluent_kafka.admin import AdminClient
    md=AdminClient({'bootstrap.servers':bootstrap}).list_topics(timeout=15)
    if RAW_TOPIC not in md.topics or md.topics[RAW_TOPIC].error:
        raise RuntimeError(f'P0 raw topic unavailable: {RAW_TOPIC}')
    count=len(md.topics[RAW_TOPIC].partitions)
    if count<3:
        raise RuntimeError(f'EXPECTED_THREE_SOURCE_PARTITIONS: {RAW_TOPIC} has {count}')
    return count


def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--mode',choices=('separate-runs','split-user'),default='separate-runs')
    ap.add_argument('--execute',action='store_true',help='Required to write to isolated P0 topics')
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--pace-sec',type=float,default=0.6)
    args=ap.parse_args(argv)
    if not 0<=args.pace_sec<=5:
        ap.error('pace-sec must be in [0,5]')
    if not args.execute:
        print('PLAN ONLY: mode=',args.mode)
        print('Will publish to isolated P0 source',RAW_TOPIC,'and marker',MARKER_TOPIC)
        if args.mode=='separate-runs':
            print('3 distinct (run,user) groups; 4 source records each in partitions 0,1,2; seals published AFTER all 12 records')
            print('Expected: each group remains on ONE source partition; independent archive certification may PASS')
        else:
            print('One (run,user), 6 records deliberately spread across 3 source partitions')
            print('Expected: existing certified audit rejects with "Same source run/user spans multiple partitions"')
        print('This operation never publishes semantic events and never modifies ksqlDB queries.')
        return 0

    from confluent_kafka import Producer
    count=validate_partition_count(args.bootstrap)
    producer=Producer({'bootstrap.servers':args.bootstrap,'acks':'all','enable.idempotence':True})
    token=uuid.uuid4().hex[:10]
    base=(time.time_ns()//1_000_000//5000)*5000
    if args.mode=='separate-runs':
        groups=[dict(run_id=f'p0_sealed_t12_{token}_p{p}',
                     user_id=f'p0_sealed_user_t12_{token}_p{p}', partition=p,
                     event_ids=[],proofs=[]) for p in range(3)]
        send_plan=[(i,g) for i in range(4) for g in groups]
    else:
        groups=[dict(run_id=f'p0_sealed_t12_split_{token}',
                     user_id=f'p0_sealed_user_t12_split_{token}',partition=None,
                     event_ids=[],proofs=[])]
        send_plan=[(i,groups[0]) for i in range(6)]

    print('SOURCE_PARTITIONS',count,flush=True)
    for i,g in send_plan:
        p = g['partition'] if g['partition'] is not None else i%3
        event=make_event(g['run_id'],g['user_id'],i,base)
        key=g['user_id'].encode('utf-8')
        value=canonical(event)
        actual_p,offset=produce_ack(producer,p,key,value)
        g['event_ids'].append(event['event_id'])
        g['proofs'].append(record_proof(actual_p,offset,key,value))
        print('RAW_ACK',f"run={g['run_id']}",f'step={i}',f'partition={actual_p}',f'offset={offset}',flush=True)
        if args.pace_sec:
            time.sleep(args.pace_sec)
    # No source events are produced after this snapshot, for any group.
    lows,highs=source_offsets(args.bootstrap)
    ensure_marker_topic(args.bootstrap)
    producer_instance=uuid.uuid4().hex
    result=[]
    for g in groups:
        marker=build_marker(g['run_id'],g['user_id'],g['proofs'],g['event_ids'],
                            highs,lows,producer_instance)
        checked_produce(producer,MARKER_TOPIC,g['run_id'].encode(),canonical(marker))
        obj={ 'run_id':g['run_id'],'user_id':g['user_id'],
              'marker_id':marker['marker_id'],
              'source_partitions':sorted({p['partition'] for p in g['proofs']}),
              'raw_count':len(g['proofs']),
              'source_snapshot_high':marker['raw_snapshot_high_offsets']}
        result.append(obj)
        print('RUN_SEALED',json.dumps(obj,sort_keys=True),flush=True)
    report={'test':'P0-T01-12A','mode':args.mode,'run_groups':result,
            'expected_behavior':'POSITIVE_INDEPENDENT_RUN_CERTIFICATIONS' if args.mode=='separate-runs'
                     else 'NEGATIVE_SAME_USER_SPANS_SOURCE_PARTITIONS',
            'raw_topic':RAW_TOPIC,'marker_topic':MARKER_TOPIC,
            'cannot_certify_later_if_source_topic_appends':True,
            'does_not_publish_semantic_events':True}
    path=ROOT/'runs'/f'p0_t12_partition_probe_{token}.json'
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(report,sort_keys=True,indent=2)+'\n')
    print('T12_RESULT',json.dumps(report,sort_keys=True),flush=True)
    print('REPORT',str(path),flush=True)
    return 0

if __name__=='__main__':
    raise SystemExit(main())
