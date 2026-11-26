#!/usr/bin/env python3
"""Read-only P0 T13-A replay of existing CHANGES topic against sealed archive.

No Kafka writes. No ksqlDB writes. No automatic finalization / watermark.
Replays updates for a sealed run (single changelog partition per user),
compares shadow active rules with the independent run-scoped archive audit.
"""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'rule_engine'))
sys.path.insert(0,str(ROOT/'experiments'))
from p0_t13_provisional_shadow import ProvisionalSemanticShadow
from p0_closed_run_audit import read_snapshot, extract_changes
from p0_certified_run_pipeline import validate_bounds
from p0_certify_run_scoped import validate_and_prepare_run_scoped
from p0_run_completion_protocol import MARKER_TOPIC, RAW_TOPIC

CHANGES_TOPIC = 'risk_windows_p0_changes_min1'


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--run-id',required=True)
    p.add_argument('--bootstrap',default='localhost:9092')
    p.add_argument('--timeout-sec',type=float,default=90)
    p.add_argument('--report')
    a=p.parse_args(argv)
    if not a.run_id.startswith('p0_sealed_') or a.timeout_sec<=0:
        p.error('Requires a sealed P0 run and positive timeout')
    path=Path(a.report or f'runs/p0_t13_shadow_{a.run_id}.json')
    from confluent_kafka import Consumer
    c=Consumer({'bootstrap.servers':a.bootstrap,
                'group.id':'p0_t13_shadow_'+uuid.uuid4().hex,
                'enable.auto.commit':False, 'enable.auto.offset.store':False,
                'auto.offset.reset':'earliest'})
    try:
        raw,rl,rh=read_snapshot(c,RAW_TOPIC,a.timeout_sec)
        markers,ml,mh=read_snapshot(c,MARKER_TOPIC,a.timeout_sec)
        changes,cl,ch=read_snapshot(c,CHANGES_TOPIC,a.timeout_sec)
        bounds={RAW_TOPIC:(rl,rh),MARKER_TOPIC:(ml,mh),CHANGES_TOPIC:(cl,ch)}
        cfg=json.loads((ROOT/'rule_engine'/'config.json').read_text())
        shadow=ProvisionalSemanticShadow(cfg)
        updates,latest=extract_changes(changes,a.run_id)
        for partition,offset,row in updates:
            shadow.on_change(partition,offset,row)
        # Only a VERIFIED ARCHIVED RUN can be compared against certified events.
        audit,events,cert_id,seal=validate_and_prepare_run_scoped(
            raw,rl,rh,markers,a.run_id,changes,cfg)
        validate_bounds(c,bounds)
        if not audit['pass']:
            raise RuntimeError('RUN_SCOPED_ARCHIVE_AUDIT_FAILED')
        comp=shadow.compare_certified_events(a.run_id,events)
        result={'run_id':a.run_id,'pass':bool(comp['pass']),
                'certificate_id':cert_id,'marker_id':seal['marker_id'],
                'raw':audit['raw_event_count'],
                'changelog_updates':len(updates),
                'final_window_snapshots':len(latest),
                'shadow':shadow.results(a.run_id),
                'certified_comparison':comp,
                'published':False,
                'safety':'READ_ONLY_REPLAY; NOT A LIVE WATERMARK OR ONLINE CONFIRMATION'}
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(result,sort_keys=True,ensure_ascii=False,
                                   indent=2)+'\n')
        print('T13_SHADOW_RESULT',json.dumps({
              'run_id':a.run_id,'pass':result['pass'],
              'changelog_updates':len(updates),
              'evaluated_windows':result['shadow']['evaluated_windows'],
              'transitions':len(result['shadow']['transitions']),
              'transition_counts':result['shadow']['transition_counts'],
              'certified_events':comp['certified_events'],
              'discrepancies':len(comp['discrepancies']),
              'published':False},sort_keys=True))
        print('REPORT',path)
        return 0 if result['pass'] else 2
    except Exception as e:
        failure={'run_id':a.run_id,'pass':False,'published':False,
                 'error':f'{type(e).__name__}: {e}',
                 'safety':'NO_KAFKA_WRITES; CERTIFICATION_FAILURE_CANNOT_PUBLISH'}
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(failure,sort_keys=True,indent=2)+'\n')
        print('T13_SHADOW_FAIL',json.dumps(failure),file=sys.stderr)
        print('REPORT',path)
        return 2
    finally:
        c.close()

if __name__ == '__main__':
    raise SystemExit(main())
