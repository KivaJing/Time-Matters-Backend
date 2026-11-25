#!/usr/bin/env python3
"""T12-C: deliberate ACK-before-SQLite-SENT failure on an isolated P0 run.

Requires previously sealed T12-A single-partition run with no prior semantic
publication. Uses a DEDICATED SQLite file but existing P0-only output topic.
Stages: prepare -> inject (intentionally exit 75) -> resume -> verify.
No raw event writes, no ksqlDB changes, no main Rule Engine side effects.
An identical Kafka record may be produced twice (at-least-once). Never use
for a production run. Do not invoke inject repeatedly.
"""
from __future__ import annotations
import argparse
import json
import os
import re
from pathlib import Path
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'experiments'))
sys.path.insert(0, str(ROOT/'rule_engine'))

from p0_closed_run_audit import read_snapshot
from p0_certified_run_pipeline import (CertifiedOutbox, OUTPUT_TOPIC,
                                        ensure_output_topic, validate_bounds,
                                        publish_pending)
from p0_check_certified_output import check_records
from p0_run_completion_protocol import RAW_TOPIC, MARKER_TOPIC
from p0_certify_run_scoped import validate_and_prepare_run_scoped

CHANGES_TOPIC = 'risk_windows_p0_changes_min1'
ALLOWED_PREFIX = 'p0_sealed_t12_'
EXIT_FAULT = 75


def guard_run(run_id):
    if not re.fullmatch(r'p0_sealed_t12_[A-Za-z0-9_]+', run_id) or '_split_' in run_id:
        raise ValueError('T12-C only accepts prior T12-A single-partition p0_sealed_t12_* runs')


def paths(run_id):
    guard_run(run_id)
    return (ROOT/'runs'/f'p0_t12c_outbox_{run_id}.sqlite',
            ROOT/'runs'/f'p0_t12c_fault_{run_id}.json',
            ROOT/'runs'/f'p0_t12c_result_{run_id}.json')


def consumer_for(bootstrap):
    from confluent_kafka import Consumer
    return Consumer({'bootstrap.servers':bootstrap,
                     'group.id':'p0_t12c_'+uuid.uuid4().hex,
                     'enable.auto.commit':False,
                     'enable.auto.offset.store':False,
                     'auto.offset.reset':'earliest'})


def certify_snapshot(consumer,run_id,timeout):
    raw,raw_low,raw_high = read_snapshot(consumer,RAW_TOPIC,timeout)
    markers,marker_low,marker_high = read_snapshot(consumer,MARKER_TOPIC,timeout)
    changes,change_low,change_high = read_snapshot(consumer,CHANGES_TOPIC,timeout)
    bounds={RAW_TOPIC:(raw_low,raw_high),
            MARKER_TOPIC:(marker_low,marker_high),
            CHANGES_TOPIC:(change_low,change_high)}
    cfg=json.loads((ROOT/'rule_engine'/'config.json').read_text())
    audit,events,cert,seal=validate_and_prepare_run_scoped(
        raw,raw_low,raw_high,markers,run_id,changes,cfg)
    validate_bounds(consumer,bounds)
    if not audit['pass'] or not events or not cert:
        raise RuntimeError('SOURCE_SEAL_OR_AGGREGATE_CERTIFICATION_FAILED')
    return audit,events,cert,seal,bounds


def snapshot_output(consumer,timeout):
    return read_snapshot(consumer,OUTPUT_TOPIC,timeout)


def expected_from_store(store,run_id):
    cert=store.db.execute('SELECT certificate_id FROM certificate WHERE run_id=?',
                          (run_id,)).fetchone()
    if not cert:
        raise RuntimeError('T12C_OUTBOX_HAS_NO_CERTIFICATE')
    rows=store.db.execute('SELECT event_id,payload,status FROM outbox WHERE run_id=?',
                          (run_id,)).fetchall()
    if not rows:
        raise RuntimeError('T12C_OUTBOX_HAS_NO_EVENTS')
    return cert[0],{eid:payload for eid,payload,_ in rows}, {eid:status for eid,_,status in rows}


def check_fault_expectation(rows,run_id,cert,expected,fault_id):
    report=check_records(rows,run_id,cert,expected)
    duplicates=report['duplicate_physical_ids']
    exact_duplicates=(duplicates=={fault_id:2})
    total_physical=(report['physical_records']==len(expected)+1)
    report.update({'fault_event_id':fault_id,
                   'expected_physical_records':len(expected)+1,
                   'exact_expected_duplicate':exact_duplicates,
                   'exact_physical_count':total_physical,
                   't12c_pass':bool(report['pass'] and exact_duplicates and total_physical and
                                   report['unique_ids']==len(expected))})
    return report


def atomic_json(path, data):
    path.parent.mkdir(parents=True,exist_ok=True)
    tmp=path.with_name(path.name+'.tmp_'+uuid.uuid4().hex)
    with tmp.open('x',encoding='utf-8') as f:
        json.dump(data,f,indent=2,sort_keys=True)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp,path)


def send_ack_without_mark(bootstrap, event_id,payload):
    from confluent_kafka import Producer
    from p0_certified_run_pipeline import OUTPUT_TOPIC
    p=Producer({'bootstrap.servers':bootstrap,'acks':'all','enable.idempotence':True})
    receipts=[]
    errors=[]
    def delivered(err,msg):
        if err: errors.append(str(err))
        else: receipts.append({'partition':msg.partition(),'offset':msg.offset()})
    obj=json.loads(payload)
    if obj['semantic_event_id']!=event_id:
        raise ValueError('Outbox event ID mismatch')
    p.produce(OUTPUT_TOPIC,key=obj['user_id'].encode('utf-8'),
              value=payload.encode('utf-8'),on_delivery=delivered)
    pending=p.flush(20)
    if pending or errors or len(receipts)!=1:
        raise RuntimeError(f'Kafka ack not verified; pending={pending}, error={errors}')
    return receipts[0]


def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--run-id',required=True)
    ap.add_argument('--stage',required=True,choices=('prepare','inject','resume','verify'))
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--timeout-sec',type=float,default=90)
    args=ap.parse_args(argv)
    guard_run(args.run_id)
    if args.timeout_sec<=0:
        ap.error('--timeout-sec must be positive')
    db_path,fault_path,report_path=paths(args.run_id)

    if args.stage=='inject':
        # The purpose of this stage is to kill itself *after* a confirmed Kafka ACK.
        # It must have been prepared in advance and only run once.
        if not db_path.exists():
            raise RuntimeError('RUN_PREPARE_FIRST')
        if fault_path.exists():
            raise RuntimeError('FAULT_STAGE_ALREADY_ATTEMPTED; do not inject again')

    if args.stage in ('prepare','inject','resume'):
        c=consumer_for(args.bootstrap)
        try:
            audit,events,cert,seal,bounds=certify_snapshot(
                c,args.run_id,args.timeout_sec)
            if args.stage in ('prepare','inject'):
                ensure_output_topic(args.bootstrap)
                rows,_,_=snapshot_output(c,args.timeout_sec)
                preexisting=[(p,o) for p,o,k,v in rows if v and
                             json.loads(v).get('run_id')==args.run_id]
                if preexisting:
                    raise RuntimeError('TARGET_RUN_ALREADY_PUBLISHED; choose an unpublished T12-A run')
            validate_bounds(c,bounds)
            if args.stage=='prepare':
                if db_path.exists() or fault_path.exists():
                    raise RuntimeError('T12C_STATE_ALREADY_EXISTS; do not overwrite staged test')
                db=CertifiedOutbox(db_path)
                try:
                    db.prepare(args.run_id,cert,events)
                    scert,expected,statuses=expected_from_store(db,args.run_id)
                    if scert!=cert or any(s!='PENDING' for s in statuses.values()):
                        raise RuntimeError('UNEXPECTED_PREPARED_OUTBOX_STATE')
                finally:
                    db.close()
                print('T12C_PREPARED',json.dumps({'run_id':args.run_id,
                    'certificate_id':cert,'events':len(events),
                    'state_db':str(db_path),'fault_file':str(fault_path)},sort_keys=True),flush=True)
                return 0

            if args.stage=='inject':
                db=CertifiedOutbox(db_path)
                try:
                    scert,expected,statuses=expected_from_store(db,args.run_id)
                    if scert!=cert or len(expected)!=len(events) or any(
                            s!='PENDING' for s in statuses.values()):
                        raise RuntimeError('OUTBOX_NO_LONGER_IN_PRISTINE_PREPARED_STATE')
                    # Match the event production order used by publish_pending().
                    event_id,payload=db.pending(args.run_id)[0]
                    atomic_json(fault_path,{'run_id':args.run_id,
                        'phase':'INTENT_WRITTEN_BEFORE_SEND',
                        'event_id':event_id,'certificate_id':cert})
                    validate_bounds(c,bounds)
                    receipt=send_ack_without_mark(args.bootstrap,event_id,payload)
                    atomic_json(fault_path,{'run_id':args.run_id,
                        'phase':'KAFKA_ACK_CONFIRMED_SQLITE_STILL_PENDING',
                        'event_id':event_id,'certificate_id':cert,
                        'receipt':receipt})
                    print('T12C_INJECTED_ACK_BEFORE_SQLITE_SENT',json.dumps({
                        'run_id':args.run_id,'event_id':event_id,
                        'kafka_receipt':receipt,
                        'expected_exit_code':EXIT_FAULT,
                        'sqlite_state':'PENDING'},sort_keys=True),flush=True)
                    # This is deliberate ungraceful process exit; kernel releases SQLite lock.
                    os._exit(EXIT_FAULT)
                finally:
                    db.close()  # Not executed when os._exit fires.

            if args.stage=='resume':
                if not fault_path.exists():
                    raise RuntimeError('NO_INJECTED_FAULT_PROOF')
                fault=json.loads(fault_path.read_text())
                if fault.get('phase')!='KAFKA_ACK_CONFIRMED_SQLITE_STILL_PENDING' or \
                        fault.get('run_id')!=args.run_id or fault.get('certificate_id')!=cert:
                    raise RuntimeError('NO_CONFIRMED_AFTER_ACK_FAULT: do not assume exactly one duplicate')
                db=CertifiedOutbox(db_path)
                try:
                    scert,expected,statuses=expected_from_store(db,args.run_id)
                    if scert!=cert:
                        raise RuntimeError('OUTBOX_CERTIFICATE_CHANGED')
                    db.prepare(args.run_id,cert,events)
                    print('T12C_BEFORE_RESUME',json.dumps({'run_id':args.run_id,
                        'pending':len(db.pending(args.run_id)),
                        'sent':sum(s=='SENT' for s in statuses.values())},sort_keys=True),flush=True)
                    validate_bounds(c,bounds)
                    attempted=publish_pending(args.bootstrap,db,args.run_id)
                    scert,expected,statuses=expected_from_store(db,args.run_id)
                    if any(s!='SENT' for s in statuses.values()):
                        raise RuntimeError('RESUME_DID_NOT_FINISH_OUTBOX')
                finally:
                    db.close()
                print('T12C_RESUMED',json.dumps({'run_id':args.run_id,
                    'attempted':attempted,'unique_outbox_ids':len(expected)},sort_keys=True),flush=True)
        finally:
            c.close()

    # Verify stage is read-only; after resume we also verify directly.
    if args.stage in ('resume','verify'):
        if not db_path.exists() or not fault_path.exists():
            raise RuntimeError('MISSING_T12C_STATE')
        fault=json.loads(fault_path.read_text())
        if fault.get('phase')!='KAFKA_ACK_CONFIRMED_SQLITE_STILL_PENDING':
            raise RuntimeError('NO_CONFIRMED_FAULT_ACK')
        db=CertifiedOutbox(db_path)
        try:
            cert,expected,statuses=expected_from_store(db,args.run_id)
        finally:
            db.close()
        if any(s!='SENT' for s in statuses.values()):
            raise RuntimeError('OUTBOX_STILL_PENDING')
        c=consumer_for(args.bootstrap)
        try:
            rows,_,high=snapshot_output(c,args.timeout_sec)
        finally:
            c.close()
        result=check_fault_expectation(rows,args.run_id,cert,expected,fault['event_id'])
        result['output_high_offsets']=high
        result['sqlite_status_counts']={'SENT':len(expected)}
        report_path.parent.mkdir(parents=True,exist_ok=True)
        atomic_json(report_path,result)
        print('T12C_VERIFY_RESULT',json.dumps({
            'pass':result['t12c_pass'],
            'run_id':args.run_id,
            'unique_ids':result['unique_ids'],
            'physical_records':result['physical_records'],
            'duplicate_physical_ids':result['duplicate_physical_ids'],
            'conflicting_payload_ids':result['conflicting_payload_ids'],
            'missing_ids':result['missing_ids'],
            'report':str(report_path)},sort_keys=True),flush=True)
        return 0 if result['t12c_pass'] else 2
    return 0

if __name__=='__main__':
    try:
        raise SystemExit(main())
    except Exception as exc:
        print('T12C_ERROR',f'{type(exc).__name__}: {exc}',file=sys.stderr,flush=True)
        raise SystemExit(2)
