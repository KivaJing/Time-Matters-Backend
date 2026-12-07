#!/usr/bin/env python3
"""Offline replay of actual 06B archived raw, progress, and CEP changes.
No Kafka writes, no model calls. All archived records are loaded before
release: semantics/lineage only, not wall-clock timing or legacy runtime.
"""
import argparse
import copy
import hashlib
import json
from pathlib import Path, PurePosixPath
import tarfile
from test_revision_upstream import CONFIG, build_semantic_event
from rule_engine.confirmed_pipeline import ConfirmedPipeline
from revision_runtime import canonical, write_json_atomic
from revision_trajectory_audit import verify_trajectory


def sha_file(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
    return h.hexdigest()


def replay(up, mode, precision):
    tag=up['raw'][0]['value']['run_id'];users=sorted({r['value']['user_id'] for r in up['raw']})
    cfg=copy.deepcopy(CONFIG);cfg['confirmed_pipeline'].update(trajectory_mode=mode,state_precision=precision,publication_policy='all_matched_windows')
    engine=ConfirmedPipeline(tag,users,cfg,build_semantic_event)
    for r in up['raw']:engine.on_raw(0,r['offset'],r['key'].encode(),canonical(r['value']))
    for r in up['markers']:engine.on_marker(0,r['offset'],r['value']['user_id'].encode(),canonical(r['value']))
    for r in up['changes']:engine.on_change(0,r['offset'],None,canonical(r['value']))
    n=engine.advance_ready(lambda e:{'partition':0,'offset':len(engine.generated)},lambda:0)
    assert engine.complete() and n==len(up['markers']) and not any(engine.members.values())
    new=engine.report();audit=verify_trajectory(new)
    if mode=='hopping':
        def signature(x):
            return sorted((r['user_id'],r['window_start_ms'],r['window_end_ms'],r['all_rules'],r['dominant_rule'],r['outcome']) for r in x['window_ledger'])
        assert signature(up)==signature(new),'Archived hopping-window rule result changed'
    return audit, new['dominant_counts'], new['candidate_counts']


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--archive',type=Path,required=True);p.add_argument('--out',type=Path,required=True);a=p.parse_args()
    if not __debug__:p.error('Run without -O')
    a.out.parent.mkdir(parents=True,exist_ok=True)
    if a.out.exists():raise FileExistsError(a.out)
    result=dict(pass_=False,scope='OFFLINE_ACTUAL_06B_ARCHIVE_REPLAY_NOT_NEW_BROKER_OR_MODEL_EXPERIMENT',archive_sha256=sha_file(a.archive),runs=[])
    try:
        with tarfile.open(a.archive,'r:gz') as t:
            entries={}
            for m in t:
                if not m.isfile():continue
                if m.name in entries:raise ValueError('Duplicate archive entry')
                entries[m.name]=m
            matrix_files=[x for x in entries if x.startswith('runs/matrix_') and x.endswith('/matrix.json')]
            assert len(matrix_files)==1
            def data(name):
                with t.extractfile(entries[name]) as f:return f.read()
            matrix=json.loads(data(matrix_files[0]));assert matrix['suite']=='workload' and matrix['pass'] and len(matrix['runs'])==12
            for entry in matrix['runs']:
                assert entry['pass'];name=PurePosixPath(entry['run_path']).parent.name
                path='runs/'+name+'/'; b=data(path+'report.json');assert hashlib.sha256(b).hexdigest()==entry['report_sha256']
                report=json.loads(b);up=json.loads(data(path+'upstream.json'));source=json.loads(data(path+'source.json'))
                assert report['pass'] and up['complete'] and source['pass_']
                assert report['source_hashes']==matrix['source_hashes']
                assert [(r['offset'],r['value']) for r in up['raw']]==[(r['offset'],r['value']) for r in source['raw']]
                assert [(r['offset'],r['value']) for r in up['markers']]==[(r['offset'],r['value']) for r in source['markers']]
                assert [r['value'] for r in up['generated']]==report['input']==[r['value'] for r in report['records']['input']]
                signatures=set()
                for mode in ('hopping','disjoint','raw'):
                    audit,dominant,candidates=replay(up,mode,source['precision']);signatures.add(audit['aggregate_signature'])
                    row=dict(run_id=name,profile=entry['profile'],seed=entry['seed'],method=mode,report_sha256=entry['report_sha256'],raw_records=len(up['raw']),windows=len(up['window_ledger']),trajectory=audit,dominant_counts=dominant,candidate_counts=candidates)
                    result['runs'].append(row)
                    print('TRAJECTORY_REPLAY',name,entry['profile'],entry['seed'],mode,audit['rules'],flush=True)
                assert len(signatures)==1,'Aggregate signatures differ across trajectory methods'
        assert len(result['runs'])==36
        result['pass_']=True
    finally:
        write_json_atomic(a.out,result)
    print('REVISION_TRAJECTORY_ARCHIVE_REPLAY_PASS',len(result['runs']),flush=True)

if __name__=='__main__':main()
