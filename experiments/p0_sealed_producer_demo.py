#!/usr/bin/env python3
"""Produce fresh, isolated P0 test run, and publish producer-owned seal.

Source messages and marker are sent by the SAME producer instance.  Do not reuse
this as a production producer without stronger lifecycle ownership controls.
"""
import argparse
import json
from pathlib import Path
import sys
import time
import uuid

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
from p0_run_completion_protocol import SealedProducer


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--pace-sec',type=float,default=0.6,
                    help='Slow sequential sends to allow ksqlDB to process updates')
    args=ap.parse_args()
    if not 0 <= args.pace_sec <= 10:
        ap.error('pace-sec must be from 0 to 10')
    token=uuid.uuid4().hex[:12]
    run_id='p0_sealed_'+token
    user_id='p0_sealed_user_'+token
    # Event-time aligned to 5-second hops. Four events make R1 likely in several
    # windows, but raw-vs-ksql certification, not rule count, is the acceptance gate.
    base=(time.time_ns()//1_000_000//5000)*5000
    values=[(5,5,5,5),(8,8,3,3),(9,9,2,2),(8,8,2,2)]
    producer=SealedProducer(args.bootstrap,run_id,user_id)
    for i,(cr,st,mo,se) in enumerate(values):
        event={'run_id':run_id,'user_id':user_id,'event_id':f'{run_id}_{i:03d}',
               'timestamp':base+i*5000,'sent_at_ms':time.time_ns()//1_000_000,
               'event_type':'ema_state','logical_step':i,
               'logical_minutes_per_step':5.0,
               'craving':cr,'stress':st,'motivation':mo,'self_efficacy':se,
               'strategy_use':3,'receptivity':1,'is_moving':0,'in_meeting':0,
               'location_type':'p0_sealed_demo','scenario':'p0_sealed_producer_e2e'}
        p,o=producer.send(event)
        print('RAW_ACK', 'run=',run_id,'step=',i,'partition=',p,'offset=',o,flush=True)
        if i<len(values)-1 and args.pace_sec:
            time.sleep(args.pace_sec)
    marker=producer.seal()
    report={'run_id':run_id,'user_id':user_id,'marker_id':marker['marker_id'],
            'expected_raw':marker['expected_raw'],'source_offsets':marker['raw_snapshot_high_offsets'],
            'marker_topic':'p0_run_completion_v1',
            'scope':'PRODUCER_ACKED_RUN_COMPLETION_NOT_ONLINE_WATERMARK'}
    print('RUN_SEALED',json.dumps(report,sort_keys=True),flush=True)
    path=ROOT/'runs'/f'p0_run_completion_{run_id}.json'
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps({'report':report,'marker':marker},indent=2,sort_keys=True)+'\n')
    print('REPORT',path)
    return 0


if __name__=='__main__':
    raise SystemExit(main())
