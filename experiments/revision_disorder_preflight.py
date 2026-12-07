#!/usr/bin/env python3
"""Check every planned arm against 06C1's actual ordered input/ledger.
New arrivals and CEP are simulated here; full live comparisons are separate.
"""
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import tarfile
import sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from revision_runtime import write_json_atomic
from revision_disorder_audit import audit
from revision_evaluation_matrix import profiles
from test_revision_disorder import simulated_run, profile_params


def historical(archive):
    with tarfile.open(archive,'r:gz') as t:
        members={m.name:m for m in t.getmembers() if m.isfile()}
        matrices=[p for p in members if p.startswith('runs/matrix_') and p.endswith('/matrix.json')]
        assert len(matrices)==1
        def read(p):return t.extractfile(members[p]).read()
        matrix=json.loads(read(matrices[0]));assert matrix['suite']=='trajectory' and matrix['pass'] and len(matrix['runs'])==9
        result={}
        for entry in matrix['runs']:
            if entry['profile']!='raw':continue
            p='runs/'+PurePosixPath(entry['run_path']).parent.name+'/'
            b=read(p+'report.json');assert hashlib.sha256(b).hexdigest()==entry['report_sha256']
            report=json.loads(b);source=json.loads(read(p+'source.json'));up=json.loads(read(p+'upstream.json'))
            assert report['pass'] and source['pass_'] and up['complete'] and up['trajectory_mode']=='raw'
            assert source['raw'] and len(source['raw'])==18*48
            assert [(r['offset'],r['value']) for r in source['raw']]==[(r['offset'],r['value']) for r in up['raw']]
            assert [(r['offset'],r['value']) for r in source['markers']]==[(r['offset'],r['value']) for r in up['markers']]
            result[entry['seed']]=audit(source,up)
        assert set(result)=={42,43,44}
        return result


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--archive',type=Path,required=True);p.add_argument('--out',type=Path,required=True);a=p.parse_args()
    if not __debug__:p.error('Run without -O')
    if a.out.exists():raise FileExistsError(a.out)
    a.out.parent.mkdir(parents=True,exist_ok=True)
    def sha(path):
        h=hashlib.sha256()
        with path.open('rb') as f:
            for block in iter(lambda:f.read(1024*1024),b''):h.update(block)
        return h.hexdigest()
    root=Path(__file__).resolve().parents[1]
    result=dict(pass_=False,scope='SIMULATED_ACK_AND_INDEPENDENT_CEP_FOLD_MATCHED_TO_HISTORICAL_06C1_NOT_NEW_LIVE_RESULTS',historical={},runs=[],archive_sha256=sha(a.archive),source_hashes={p:sha(root/p) for p in ('simulator/revision_source.py','rule_engine/confirmed_pipeline.py','rule_engine/window_contract.py','rule_engine/trajectory.py','experiments/revision_disorder_audit.py','experiments/revision_disorder_preflight.py','experiments/test_revision_disorder.py','experiments/revision_evaluation_matrix.py')},delivery_pairs={})
    try:
        result['historical']=historical(a.archive)
        for seed,baseline in result['historical'].items():
            for name in profiles('disorder'):
                bound,grace,holdback=profile_params(name)
                row,source,up=simulated_run(bound,grace,seed=seed,users=18,steps=48,holdback=holdback)
                row.update(seed=seed,profile=name,disorder_seed=source['disorder_seed'],windows=len(up['window_ledger']),semantic_candidates=up['candidate_counts'],dominant=up['dominant_counts'])
                row['historical_match']=all(row[k]==baseline[k] for k in ('raw_signature','window_rule_support_signature'))
                result['runs'].append(row)
                key=f'{seed}:{bound}';delivery={'arrival':row['arrival_order_signature'],'plan':source['delivery_plan_sha256'],'seed':source['disorder_seed']}
                assert result['delivery_pairs'].setdefault(key,delivery)==delivery
                assert row['historical_match'],('Historical logical/window/rule/support mismatch',seed,name)
                print('DISORDER_PREFLIGHT',seed,name,'late',row['global_late_count'],'user_late',row['per_user_late_count'],'max_ms',row['max_global_lateness_ms'],'windows',row['windows'],flush=True)
        assert len(result['runs'])==27
        result['pass_']=True
    finally:write_json_atomic(a.out,result)
    print('REVISION_DISORDER_PREFLIGHT_PASS',len(result['runs']),flush=True)

if __name__=='__main__':main()
