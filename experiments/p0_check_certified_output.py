#!/usr/bin/env python3
"""Read-only Kafka verification of isolated P0 closed-run-certified semantic events.

Physical duplicates with identical semantic_event_id are allowed by the
at-least-once outbox and must be deduplicated downstream; conflicting payloads
for the same semantic_event_id are a FAIL.
"""
from collections import Counter, defaultdict
import argparse
import json
from pathlib import Path
import sqlite3
import sys
import uuid

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
from p0_closed_run_audit import read_snapshot
from p0_certified_run_pipeline import OUTPUT_TOPIC, canonical


def check_records(rows,run_id,certificate_id,expected):
    found=defaultdict(list)
    for part,off,key,value in rows:
        if not value:
            continue
        obj=json.loads(value)
        if obj.get('run_id')!=run_id:
            continue
        event_id=obj.get('semantic_event_id')
        found[event_id].append(canonical(obj).decode('utf-8'))
    unexpected=sorted(set(found)-set(expected))
    missing=sorted(set(expected)-set(found))
    conflict=sorted(k for k,vals in found.items()
                    if len(set(vals))!=1 or (k in expected and vals[0]!=expected[k]))
    wrong_proof=sorted(k for k,vals in found.items()
                       if k in expected and json.loads(vals[0]).get('certificate_id')!=certificate_id)
    invalid_lineage=sorted(k for k,vals in found.items()
       if not json.loads(vals[0]).get('source_window_id') or
       json.loads(vals[0]).get('_p0_isolated_pilot') is not True)
    duplicates={k:len(v) for k,v in found.items() if len(v)>1}
    report={'run_id':run_id,'topic':OUTPUT_TOPIC,
        'physical_records':sum(map(len,found.values())),
        'unique_ids':len(found),'outbox_expected_ids':len(expected),
        'missing_ids':missing,'unexpected_ids':unexpected,
        'conflicting_payload_ids':conflict,
        'wrong_certificate_ids':wrong_proof,'invalid_lineage_ids':invalid_lineage,
        'duplicate_physical_ids':duplicates,
        'rule_counts':dict(Counter(json.loads(vals[0]).get('rule_id') for vals in found.values())),
        'pass':not (missing or unexpected or conflict or wrong_proof or invalid_lineage)}
    return report


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--run-id',required=True)
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--state-db',default='runs/p0_certified_outbox_v1.sqlite')
    ap.add_argument('--timeout-sec',type=float,default=75)
    args=ap.parse_args()
    if not args.run_id.startswith('p0_'):
        ap.error('Only P0 run IDs allowed')
    if not Path(args.state_db).exists():
        ap.error('Missing outbox database; publish only after certified preview')
    db=sqlite3.connect(args.state_db)
    try:
        rec=db.execute('SELECT certificate_id FROM certificate WHERE run_id=?',
                       (args.run_id,)).fetchone()
        if not rec:
            raise RuntimeError('No outbox certificate for run')
        certificate_id=rec[0]
        payloads=db.execute('SELECT event_id,payload,status FROM outbox WHERE run_id=?',
                            (args.run_id,)).fetchall()
    finally:
        db.close()
    if any(state!='SENT' for _,_,state in payloads):
        raise RuntimeError('Outbox has unsent events: restart certified --publish command')
    expected={eid:payload for eid,payload,_ in payloads}
    from confluent_kafka import Consumer
    c=Consumer({'bootstrap.servers':args.bootstrap,
                'group.id':'p0_cert_verify_'+uuid.uuid4().hex,
                'enable.auto.commit':False,'auto.offset.reset':'earliest'})
    try:
        rows,_,high=read_snapshot(c,OUTPUT_TOPIC,args.timeout_sec)
    finally:
        c.close()
    report=check_records(rows,args.run_id,certificate_id,expected)
    report['output_snapshot_offsets_high']=high
    print(json.dumps(report,indent=2,ensure_ascii=False,sort_keys=True))
    print('PASS: Kafka published IDs match SQLite outbox, stable lineage' if report['pass']
          else 'FAIL: Kafka output differs from certificate/outbox')
    return 0 if report['pass'] else 2


if __name__=='__main__':
    raise SystemExit(main())
