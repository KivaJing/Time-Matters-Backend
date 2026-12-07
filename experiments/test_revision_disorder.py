#!/usr/bin/env python3
"""Finite-source disorder regression with simulated ACK/CEP; not a live broker test."""
import argparse
import copy
import json
import os
import unittest
from collections import Counter, defaultdict
from unittest.mock import patch
from test_revision_upstream import Fixture, CONFIG, BASE, TAG, raw, canonical, expected_windows
from test_revision_workload import fake_source
from rule_engine.window_contract import membership_keys, compare_windows
from simulator.revision_source import schedule, disorder_plan
from revision_trajectory_audit import verify_trajectory
from revision_disorder_audit import audit
from revision_evaluation_matrix import plan, profiles
from ksqldb.deploy_ksql import build_revision_sql
from pathlib import Path


def config(bound, grace, holdback=None):
    cfg=copy.deepcopy(CONFIG)
    cfg['confirmed_pipeline'].update(state_precision='continuous',trajectory_mode='raw',grace_ms=grace*1000,bounded_disorder=bool(bound))
    if holdback is not None:cfg['confirmed_pipeline']['release_holdback_ms']=holdback*1000
    return cfg


def profile_params(name):
    parts=name.removeprefix('delay').split('_g');bound=int(parts[0]);grace=int(parts[1].split('_h')[0]);holdback=int(parts[1].split('_h')[1]) if '_h' in parts[1] else None
    return bound,grace,holdback


def simulated_run(bound,grace,seed=42,users=3,steps=12,holdback=None):
    with patch.dict(os.environ,REVISION_DISORDER_SEC=str(bound),REVISION_GRACE_SEC=str(grace)):
        source=fake_source('sustained_risk','continuous',behavior_seed=seed,users=users,steps=steps)
    f=Fixture(tuple('user_'+str(i+1) for i in range(users)),config=config(bound,grace,holdback))
    markers=iter(source['markers']);m=next(markers,None);counts=Counter()
    for r in source['raw']:
        e=r['value'];u=e['user_id'];f.add(e);counts[u]+=1
        # Independent fold of raw records accumulated to this physical offset.
        expected=expected_windows(f.engine.raw[u])
        for k in membership_keys(e,25000,5000):f.change(expected[k])
        while m and m['value']['count']<=counts[m['value']['user_id']]:
            v=m['value'];f.engine.on_marker(0,m['offset'],v['user_id'].encode(),canonical(v));m=next(markers,None)
        f.release()
    assert m is None and f.engine.complete()
    up=f.engine.report()
    actual={k:v for group in f.engine.closed.values() for k,v in group.items()}
    assert not compare_windows(expected_windows([(0,r['offset'],r['value']) for r in source['raw']]),actual)
    assert f.engine.confirmed_memberships==users*steps*5
    assert not up['rejected_raw']
    verify_trajectory(up)
    return audit(source,up),source,up


class DisorderTests(unittest.TestCase):
    def test_delivery_plan_bounds_and_repeatability(self):
        p=schedule(9,24,10,.5,2026,True)
        for bound in (0,5,15,30,60):
            d=disorder_plan(p,bound,123);self.assertEqual(d,disorder_plan(p,bound,123))
            self.assertEqual(sorted((t,u,s) for _,t,u,s in d),p)
            self.assertTrue(all(0<=a-t<=bound+1e-9 for a,t,_,_ in d))
            peak=-1
            for _,t,_,_ in d:
                self.assertLessEqual(peak-t,bound+1e-9);peak=max(peak,t)
            if bound==60:self.assertNotEqual([(t,u,s) for _,t,u,s in d],p)

    def test_short_and_long_grace_ddl(self):
        cfg=json.loads((Path(__file__).resolve().parents[1]/'ksqldb/ksql_config.json').read_text())
        for grace in (5,20,35,65):
            sql,_,_=build_revision_sql(cfg,TAG,'continuous',grace)
            self.assertIn(f'GRACE PERIOD {grace} SECONDS',sql)
            self.assertIn('PARTITIONS=1',sql);self.assertNotIn('DROP TABLE',sql)
        with self.assertRaises(ValueError):build_revision_sql(cfg,TAG,'continuous',1)

    def test_live_contract_simulated_all_profiles(self):
        baseline=None
        for name in profiles('disorder'):
            bound,grace,holdback=profile_params(name)
            a,_,_=simulated_run(bound,grace,holdback=holdback)
            sig=(a['raw_signature'],a['window_rule_support_signature'])
            if baseline is None:baseline=sig
            self.assertEqual(sig,baseline)
            if bound==60:self.assertGreater(a['per_user_late_count'],0)

    def test_zero_holdback_still_requires_matching_cep(self):
        f=Fixture(config=config(60,65,0));f.add(raw('user_1',0,BASE,stress=8));f.add(raw('user_1',1,BASE+5000,stress=9));f.add(raw('user_1',2,BASE+30000));f.marker('user_1',safe=BASE+30000)
        self.assertEqual(f.release(),0);self.assertFalse(f.engine.generated)
        f.fold('user_1');self.assertEqual(f.release(),1)
        self.assertTrue(f.engine.generated);self.assertTrue(all(r['window_end_ms']<BASE+30000 for r in f.engine.ledger))
        f.marker('user_1',True,safe=BASE+30000+90001);self.assertEqual(f.release(),1);self.assertTrue(f.engine.complete())

    def test_source_onset_and_physical_sequence(self):
        _,source,_=simulated_run(60,65)
        groups=defaultdict(list)
        for r in source['raw']:groups[r['value']['user_id']].append(r['value'])
        for es in groups.values():
            self.assertEqual([x['source_seq'] for x in es],list(range(12)))
            self.assertEqual(sorted(x['logical_step'] for x in es),list(range(12)))
            onset=None;prev=None
            for e in sorted(es,key=lambda x:x['logical_step']):
                if prev!=e['scenario']:onset=e['timestamp']
                self.assertEqual(onset,e['scenario_onset_ms']);prev=e['scenario']

    def test_unsafe_configuration_rejected_before_send(self):
        with patch.dict(os.environ,REVISION_DISORDER_SEC='60',REVISION_GRACE_SEC='5'):
            with self.assertRaisesRegex(ValueError,'grace'):fake_source('sustained_risk','continuous',users=3,steps=12)

    def test_late_after_verified_fence_explicit_record(self):
        f=Fixture(config=config(60,65));f.add(raw('user_1',0,BASE+60000));f.marker('user_1',safe=BASE+60000);f.fold('user_1');f.release()
        with self.assertRaisesRegex(ValueError,'violates previously verified fence'):f.add(raw('user_1',1,BASE))
        self.assertEqual(f.engine.report()['rejected_raw'][0]['reason'],'LATE_AFTER_VERIFIED_FENCE')
        self.assertEqual(f.engine.report()['rejected_raw'][0]['offset'],1)
        self.assertFalse(f.engine.complete())

    def test_pending_marker_checks_already_read_suffix(self):
        f=Fixture(config=config(60,65));f.add(raw('user_1',0,BASE+60000));f.marker('user_1',safe=BASE+30000)
        f.add(raw('user_1',1,BASE+10000))
        with self.assertRaisesRegex(ValueError,'Source progress promise violated'):f.release()
        self.assertFalse(f.engine.generated)

    def test_audit_rejects_tampered_suffix_promise(self):
        _,source,up=simulated_run(60,65)
        source['markers'][0]['value']['safe_time_ms']+=1000000
        with self.assertRaises(AssertionError):audit(source,up)

    def test_negative_and_positive_probe_assessment(self):
        from revision_disorder_probe import assess
        from test_revision_upstream import build_semantic_event
        from revision_runtime import progress_marker,source_prefix_next
        rows=[];prefix=''
        for seq,t in enumerate((0,60000,5000,90000)):
            e=raw('user_1',seq,BASE+t,stress=8.+seq*.1,logical_step=(0,2,1,3)[seq])
            rows.append({'offset':seq,'value':e});prefix=source_prefix_next(prefix,seq,b'user_1',canonical(e))
        for grace in (5,65):
            marker=progress_marker(TAG,'user_1',4,prefix,None,BASE+90000+25000+grace*1000+1,True,BASE)
            fold=expected_windows([(0,r['offset'],r['value']) for r in rows if grace==65 or r['offset']!=2])
            changes=[{'offset':i,'value':{**v,'ksql_emit_ts_ms':BASE+1,'ksql_latency_ms':1}} for i,v in enumerate(fold.values())]
            result=assess(TAG,grace,rows,marker,changes,CONFIG,build_semantic_event)
            self.assertTrue(result['pass_']);self.assertEqual(result['missing_window_memberships'],5 if grace==5 else 0)
            self.assertEqual(result['engine_complete'],grace==65)
            if grace==5:self.assertEqual(result['local_semantic_count'],0)
            # Invert the expected outcome: should be retained, not counted PASS.
            wrong=expected_windows([(0,r['offset'],r['value']) for r in rows if grace==5 or r['offset']!=2])
            changes=[{'offset':i,'value':{**v,'ksql_emit_ts_ms':BASE+1,'ksql_latency_ms':1}} for i,v in enumerate(wrong.values())]
            self.assertFalse(assess(TAG,grace,rows,marker,changes,CONFIG,build_semantic_event)['pass_'])

    def test_matrix_design(self):
        a=argparse.Namespace(suite='disorder',loads=[18],users=18,seeds=[42,43,44],schedule_seed=2026,mode='sustained_risk',bootstrap='localhost:9092',ksql_url='http://localhost:8088',steps=48,interval=10,jitter=.5,warmup=1,timeout=300,synchronized=False)
        items=plan(a);self.assertEqual(len(items),27)
        for item in items:
            c=item['command'];self.assertEqual(c[c.index('--seed')+1],'2026');self.assertEqual(c[c.index('--behavior-seed')+1],str(item['seed']))
            self.assertEqual(c[c.index('--trajectory-mode')+1],'raw')
        a.profiles=['delay0_g5','delay0_g65','delay60_g65','delay60_g65_h0'];a.seeds=[42];self.assertEqual(len(plan(a)),4)

if __name__=='__main__':unittest.main(verbosity=2)
