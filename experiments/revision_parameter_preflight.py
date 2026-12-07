#!/usr/bin/env python3
"""Exercise parameterized actual source and confirmed pipeline with fake ACK
transport and independently folded CEP changes. No real Kafka/Ollama/latency.
The archived raw fingerprint is the pairing gate, not a clinical ground truth.
"""
import argparse
import copy
import json
import os
from collections import Counter
from pathlib import Path
from unittest.mock import patch
from test_revision_upstream import Fixture, CONFIG, canonical, expected_windows
from test_revision_workload import fake_source
from rule_engine.window_contract import membership_keys, compare_windows
from revision_trajectory_audit import verify_trajectory
from revision_disorder_audit import audit
from revision_integrated_run import verify_upstream
from revision_evaluation_matrix import parameter_specs, expected_live_parameters, screen_parameters
from revision_parameter_screen import load_archive, sha_file, screen
from revision_runtime import fingerprint, write_json_atomic

ROOT=Path(__file__).resolve().parents[1]

def simulated_parameters(spec,seed,users=3,steps=12):
    p=expected_live_parameters(spec);size=p['window_size_ms'];advance=p['window_advance_ms']
    bound=spec['disorder_sec'];grace=spec['grace_sec'];holdback=spec['release_holdback_sec']
    with patch.dict(os.environ,REVISION_DISORDER_SEC=str(bound),REVISION_GRACE_SEC=str(grace),
                    REVISION_WINDOW_SIZE_SEC=str(spec['window_size_sec']),REVISION_WINDOW_ADVANCE_SEC=str(spec['window_advance_sec'])):
        source=fake_source('sustained_risk','continuous',behavior_seed=seed,users=users,steps=steps)
    config=copy.deepcopy(CONFIG)
    config['confirmed_pipeline'].update(state_precision='continuous',trajectory_mode='raw',grace_ms=grace*1000,
        bounded_disorder=bool(bound),release_holdback_ms=holdback*1000,window_size_ms=size,advance_ms=advance,
        min_event_count=p['min_event_count'],trajectory_delta=p['trajectory_delta'],trajectory_max_gap_ms=p['trajectory_max_gap_ms'])
    f=Fixture(tuple('user_'+str(i+1) for i in range(users)),config=config)
    marker_iter=iter(source['markers']);m=next(marker_iter,None);counts=Counter()
    for r in source['raw']:
        e=r['value'];u=e['user_id'];f.add(e);counts[u]+=1
        affected=list(membership_keys(e,size,advance))
        # Only affected window memberships need a simulated CEP update. Include
        # every raw observation in their union, then independently fold.
        lo=min(k[2] for k in affected);hi=max(k[3] for k in affected)
        expected=expected_windows([r for r in f.engine.raw[u] if lo<=r[2]['timestamp']<hi],size,advance)
        for k in affected:f.change(expected[k])
        while m and m['value']['count']<=counts[m['value']['user_id']]:
            v=m['value'];f.engine.on_marker(0,m['offset'],v['user_id'].encode(),canonical(v));m=next(marker_iter,None)
        f.release()
    assert m is None and f.engine.complete()
    up=f.engine.report();actual={k:v for group in f.engine.closed.values() for k,v in group.items()}
    expected=expected_windows([(0,r['offset'],r['value']) for r in source['raw']],size,advance)
    assert not compare_windows(expected,actual)
    assert f.engine.confirmed_memberships==sum(v['event_count'] for v in expected.values())
    assert not up['rejected_raw']
    events=[r['value'] for r in up['generated']]
    records={'input':[{'offset':r['ack']['offset'],'value':r['value']} for r in up['generated']]}
    registry={e['semantic_event_id']:fingerprint(e) for e in events}
    assert verify_upstream(source,up,records,registry,users,steps)==events
    trajectory=verify_trajectory(up);assert trajectory['parameters']==p
    disorder=audit(source,up)
    recheck=screen(up,screen_parameters(spec),verify_baseline=True)
    return source,up,dict(pass_=True,trajectory=trajectory,disorder=disorder,semantic_count=len(events),windows=len(expected),memberships=f.engine.confirmed_memberships,recheck=recheck)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--archive',type=Path,required=True);p.add_argument('--out',type=Path,required=True);p.add_argument('--seeds',nargs='+',type=int,choices=(42,43,44),default=[42,43,44]);a=p.parse_args()
    if len(set(a.seeds))!=len(a.seeds):p.error('Duplicate seeds')
    if not __debug__:p.error('Run without -O')
    if a.out.exists():raise FileExistsError(a.out)
    a.out.parent.mkdir(parents=True,exist_ok=True)
    result=dict(pass_=False,scope='SIMULATED_ACK_AND_INDEPENDENT_CEP_FOLD_NO_LIVE_LATENCY',archive_sha256=sha_file(a.archive),runs=[],source_hashes={p:sha_file(ROOT/p) for p in ('experiments/revision_parameter_preflight.py','experiments/revision_parameter_screen.py','experiments/revision_evaluation_matrix.py','experiments/revision_integrated_run.py','simulator/revision_source.py','ksqldb/deploy_ksql.py','rule_engine/confirmed_pipeline.py','rule_engine/trajectory.py','experiments/revision_trajectory_audit.py','experiments/revision_disorder_audit.py')})
    try:
        historical,_=load_archive(a.archive)
        for seed in sorted(a.seeds):
            files=historical[seed];prior=files['report.json']['disorder_audit'];paired={};delivery={}
            for name,spec in parameter_specs().items():
                source,up,row=simulated_parameters(spec,seed,18,48);row.update(seed=seed,profile=name,parameters=spec)
                d=row['disorder'];assert d['raw_signature']==prior['raw_signature']
                key=json.dumps(expected_live_parameters(spec),sort_keys=True)
                assert paired.setdefault(key,d['window_rule_support_signature'])==d['window_rule_support_signature']
                arrival=(d['arrival_order_signature'],source['delivery_plan_sha256'])
                assert delivery.setdefault(spec['disorder_sec'],arrival)==arrival
                if name in ('ordered_h5','ordered_h0','moderate_h20','moderate_h0'):
                    assert d['window_rule_support_signature']==prior['window_rule_support_signature']
                result['runs'].append(row)
                print('PARAMETER_PREFLIGHT',seed,name,'windows',row['windows'],'semantic',row['semantic_count'],flush=True)
        assert len(result['runs'])==8*len(a.seeds)
        result['pass_']=True
    finally:write_json_atomic(a.out,result)
    print('REVISION_06C3_PARAMETER_PREFLIGHT_PASS',len(result['runs']),flush=True)

if __name__=='__main__':main()
