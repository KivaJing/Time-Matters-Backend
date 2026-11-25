#!/usr/bin/env python3
"""P0-T01-11 strict producer-seal gate for the existing certified archive pipeline.

Reads THREE bounded topics: producer completion marker, P0 raw, P0 CHANGES.
No manual --closed-run assertion. Acknowledged offsets+source bytes MUST match
producer-owned marker, and the raw source topic must not advance beyond seal.

Still a BOUNDED archived run, NOT an online watermark or Kafka/SQLite EOS.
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
from p0_run_completion_protocol import (RAW_TOPIC,MARKER_TOPIC,assert_one_marker,
      verify_marker,digest)


def validate_and_prepare(raw,raw_low,raw_high,marker_rows,run_id,changes,cfg):
    """Pure fail-closed gate. Call BEFORE Kafka publishing/outbox prepare."""
    marker=assert_one_marker(marker_rows,run_id)
    seal=verify_marker(marker,raw,raw_low,raw_high)
    report,events,base_cert=validate_audit_and_build(
        raw,changes,run_id,cfg,expected_raw=marker['expected_raw'])
    if not report['pass']:
        return report,[],None,seal
    cert_id=digest({'schema':'p0-certified-producer-seal-v1',
                    'archive_certificate_id':base_cert,
                    'run_completion_marker_id':marker['marker_id']})
    for e in events:
        e['certificate_id']=cert_id
        e['certification_mode']='PRODUCER_SEALED_ARCHIVE_VERIFIED'
        e['run_completion_marker_id']=marker['marker_id']
        e['_not_live_watermark']=True
    report.update({'certificate_id':cert_id,'base_archive_certificate_id':base_cert,
                  'run_completion_marker_id':marker['marker_id'],
                  'certification_mode':'PRODUCER_SEALED_ARCHIVE_VERIFIED',
                  'seal_verification':seal,
                  'semantic_events_to_publish':len(events),
                  'output_topic':OUTPUT_TOPIC})
    return report,events,cert_id,seal


def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--run-id',required=True)
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--publish',action='store_true')
    ap.add_argument('--timeout-sec',type=float,default=90)
    ap.add_argument('--state-db',default='runs/p0_certified_outbox_v1.sqlite',
                    help='Same outbox as existing P0 archive pilot (new run IDs only)')
    ap.add_argument('--report')
    args=ap.parse_args(argv)
    if not args.run_id.startswith('p0_sealed_'):
        ap.error('Only fresh producer-owned p0_sealed_ runs supported')
    if args.timeout_sec<=0:
        ap.error('--timeout-sec must be positive')
    report_path=Path(args.report or f'runs/p0_sealed_cert_{args.run_id}.json')
    from confluent_kafka import Consumer
    c=Consumer({'bootstrap.servers':args.bootstrap,
       'group.id':'p0_sealed_cert_'+uuid.uuid4().hex,
       'enable.auto.commit':False,'enable.auto.offset.store':False,
       'auto.offset.reset':'earliest'})
    try:
        raw,raw_low,raw_high=read_snapshot(c,RAW_TOPIC,args.timeout_sec)
        markers,marker_low,marker_high=read_snapshot(c,MARKER_TOPIC,args.timeout_sec)
        changes,ch_low,ch_high=read_snapshot(c,'risk_windows_p0_changes_min1',args.timeout_sec)
        bounds={RAW_TOPIC:(raw_low,raw_high),MARKER_TOPIC:(marker_low,marker_high),
                'risk_windows_p0_changes_min1':(ch_low,ch_high)}
        cfg=json.loads((ROOT/'rule_engine'/'config.json').read_text())
        report,events,cert_id,seal=validate_and_prepare(raw,raw_low,raw_high,
            markers,args.run_id,changes,cfg)
        validate_bounds(c,bounds)
        report['input_topic_high_offsets']={topic:high for topic,(_,high) in bounds.items()}
        report['published']=False
        report['published_attempts']=0
        if not report['pass']:
            raise RuntimeError('CLOSED_RUN_ARCHIVE_AGGREGATE_MISMATCH')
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
        report_path.parent.mkdir(parents=True,exist_ok=True)
        report_path.write_text(json.dumps(report,sort_keys=True,indent=2)+'\n')
        print('SEALED_CERT_RESULT',json.dumps({
             'run_id':args.run_id,'marker_id':seal['marker_id'],
             'archive_audit_pass':True,'raw':report['raw_event_count'],
             'evaluated':report['evaluated_finalized_windows'],
             'semantic_events':len(events),'published':report['published'],
             'published_attempts':report['published_attempts'],
             'certificate_id':cert_id,'output_topic':OUTPUT_TOPIC},sort_keys=True))
        print('REPORT',report_path)
        print('BOUNDARY: producer-owned closed-run proof, not a continuous watermark')
        return 0
    except Exception as exc:
        report_path.parent.mkdir(parents=True,exist_ok=True)
        failure={'run_id':args.run_id,'pass':False,'published':False,
                 'error':f'{type(exc).__name__}: {exc}',
                 'source_scope':'P0_ONLY; producer seal and bounded archive'}
        # Preserve failed audit evidence when one was computed.
        if 'report' in locals() and isinstance(report,dict):
            failure['audit']=report
        report_path.write_text(json.dumps(failure,sort_keys=True,indent=2)+'\n')
        print('SEALED_CERT_FAIL',json.dumps(failure,ensure_ascii=False),file=sys.stderr)
        print('REPORT',report_path)
        return 2
    finally:
        c.close()


if __name__=='__main__':
    raise SystemExit(main())
