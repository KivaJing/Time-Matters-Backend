#!/usr/bin/env python3
"""P0-T01-12B: certify a previously sealed P0 run after unrelated topic appends.

This is an optional verifier for existing v1 markers, NOT a change to their
storage format, the active ksqlDB queries, or production Rule Engine. The
standard closed-run archive aggregate audit remains mandatory. By default the
command only writes a JSON report. --publish explicitly enables P0 output.
"""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import sys
import uuid

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
sys.path.insert(0,str(ROOT/'rule_engine'))
from p0_closed_run_audit import read_snapshot
from p0_certified_run_pipeline import (CertifiedOutbox,OUTPUT_TOPIC,
    validate_audit_and_build,validate_bounds,ensure_output_topic,publish_pending)
from p0_run_completion_protocol import (RAW_TOPIC,MARKER_TOPIC,
    assert_one_marker,digest)
from p0_run_scoped_seal import verify_run_scoped_marker


def validate_and_prepare_run_scoped(raw,raw_low,raw_high,marker_rows,run_id,changes,cfg):
    """Perform both exact run-source checks and full window recomputation."""
    marker=assert_one_marker(marker_rows,run_id)
    seal=verify_run_scoped_marker(marker,raw,raw_low,raw_high)
    audit,events,archive_cert=validate_audit_and_build(
        raw,changes,run_id,cfg,expected_raw=marker['expected_raw'])
    if not audit['pass']:
        return audit,[],None,seal
    # Intentionally preserves the *exact* certificate identity and event body
    # produced by the v1 sealed certification when input stays unchanged.
    cert_id=digest({'schema':'p0-certified-producer-seal-v1',
                    'archive_certificate_id':archive_cert,
                    'run_completion_marker_id':marker['marker_id']})
    for event in events:
        event['certificate_id']=cert_id
        event['certification_mode']='PRODUCER_SEALED_ARCHIVE_VERIFIED'
        event['run_completion_marker_id']=marker['marker_id']
        event['_not_live_watermark']=True
    audit.update({'certificate_id':cert_id,
                  'base_archive_certificate_id':archive_cert,
                  'run_completion_marker_id':marker['marker_id'],
                  'certification_mode':'PRODUCER_SEALED_ARCHIVE_VERIFIED',
                  'seal_verification':seal,
                  'semantic_events_to_publish':len(events),
                  'output_topic':OUTPUT_TOPIC,
                  'validation_extension':'RUN_SCOPED_SEAL_CHECK_ALLOWS_UNRELATED_POSTSEAL_APPEND'})
    return audit,events,cert_id,seal


def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--run-id',required=True)
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--timeout-sec',type=float,default=90)
    ap.add_argument('--publish',action='store_true',help='Explicit P0-only semantic Kafka publish')
    ap.add_argument('--state-db',default='runs/p0_certified_outbox_v1.sqlite')
    ap.add_argument('--report')
    args=ap.parse_args(argv)
    if not args.run_id.startswith('p0_sealed_'):
        ap.error('Only producer-sealed P0 runs are supported')
    if args.timeout_sec<=0:
        ap.error('--timeout-sec must be positive')
    target=Path(args.report or f'runs/p0_run_scoped_cert_{args.run_id}.json')
    from confluent_kafka import Consumer
    c=Consumer({'bootstrap.servers':args.bootstrap,
          'group.id':'p0_run_scoped_cert_'+uuid.uuid4().hex,
          'enable.auto.commit':False,'enable.auto.offset.store':False,
          'auto.offset.reset':'earliest'})
    try:
        raw,lo,hi=read_snapshot(c,RAW_TOPIC,args.timeout_sec)
        markers,mlo,mhi=read_snapshot(c,MARKER_TOPIC,args.timeout_sec)
        changes,clo,chi=read_snapshot(c,'risk_windows_p0_changes_min1',args.timeout_sec)
        bounds={RAW_TOPIC:(lo,hi),MARKER_TOPIC:(mlo,mhi),
                'risk_windows_p0_changes_min1':(clo,chi)}
        cfg=json.loads((ROOT/'rule_engine'/'config.json').read_text())
        report,events,cert_id,seal=validate_and_prepare_run_scoped(
            raw,lo,hi,markers,args.run_id,changes,cfg)
        validate_bounds(c,bounds)
        if not report['pass']:
            raise RuntimeError('CLOSED_RUN_ARCHIVE_AGGREGATE_MISMATCH')
        report['input_topic_high_offsets']={name:high for name,(_,high) in bounds.items()}
        report['published']=False
        report['published_attempts']=0
        if args.publish:
            validate_bounds(c,bounds)
            ensure_output_topic(args.bootstrap)
            db=CertifiedOutbox(args.state_db)
            try:
                db.prepare(args.run_id,cert_id,events)
                report['published_attempts']=publish_pending(args.bootstrap,db,args.run_id)
                report['outbox_counts']=db.counts(args.run_id)
                report['published']=not db.pending(args.run_id)
            finally:
                db.close()
        report['pass']=True
        target.parent.mkdir(parents=True,exist_ok=True)
        target.write_text(json.dumps(report,indent=2,sort_keys=True,ensure_ascii=False)+'\n')
        print('RUN_SCOPED_CERT_RESULT',json.dumps({
            'run_id':args.run_id,'archive_audit_pass':True,
            'raw':report['raw_event_count'],
            'evaluated':report['evaluated_finalized_windows'],
            'semantic_events':len(events),
            'marker_id':seal['marker_id'],
            'certificate_id':cert_id,
            'unrelated_topic_appended_records':seal['unrelated_topic_appended_records'],
            'published':report['published'],
            'published_attempts':report['published_attempts']},sort_keys=True))
        print('REPORT',target)
        print('BOUNDARY: producer-owned sealed archive, NOT online watermark or Kafka/SQLite exactly-once')
        return 0
    except Exception as exc:
        failure={'run_id':args.run_id,'pass':False,'published':False,
                 'error':f'{type(exc).__name__}: {exc}',
                 'source_scope':'P0_ONLY RUN_SCOPED_TRUSTED_SEAL'}
        if 'report' in locals() and isinstance(report,dict):
            failure['audit']=report
        target.parent.mkdir(parents=True,exist_ok=True)
        target.write_text(json.dumps(failure,indent=2,sort_keys=True,ensure_ascii=False)+'\n')
        print('RUN_SCOPED_CERT_FAIL',json.dumps(failure,ensure_ascii=False),file=sys.stderr)
        print('REPORT',target)
        return 2
    finally:
        c.close()


if __name__=='__main__':
    raise SystemExit(main())
