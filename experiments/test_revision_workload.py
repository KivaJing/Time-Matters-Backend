#!/usr/bin/env python3
"""Local 06B regression: actual source code with fake transport, independent CEP
fold fixtures. No live Kafka/ksqlDB/Ollama capacity or accuracy claim.
"""
import argparse
import copy
import json
import os
from pathlib import Path
import random
import tempfile
import types
import unittest
from unittest.mock import patch
from collections import Counter

from test_revision_upstream import Fixture, raw, CONFIG, BASE, TAG, expected_windows
from simulator import event_generator as eg, revision_source as rs
from rule_engine.window_contract import aggregate_members, membership_keys, compare_windows
from ksqldb.deploy_ksql import build_revision_sql
from revision_evaluation_matrix import plan, verify_precision_pair
from revision_eval_metrics import first_seen_comparison

GENERATORS=dict(baseline=eg.baseline_state,stress_rising=eg.stress_rising_state,
                craving_rising=eg.craving_rising_state,relapse_risk=eg.relapse_risk_state,
                low_motivation=eg.low_motivation_state)
FIELDS=('craving','stress','motivation','self_efficacy')
ROOT=Path(__file__).resolve().parents[1]
CONTINUOUS=copy.deepcopy(CONFIG);CONTINUOUS['confirmed_pipeline']['state_precision']='continuous'


def fake_source(mode,precision,behavior_seed=42,users=3,steps=48):
    with tempfile.TemporaryDirectory() as d:
        work=Path(d);topics={k:TAG+'_'+k for k in ('raw','progress')};records={k:[] for k in topics.values()}
        def ack(producer,topic,key,value):
            offset=len(records[topic]);records[topic].append(json.loads(value));return offset
        env=dict(REVISION_USERS=str(users),REVISION_STEPS=str(steps),REVISION_INTERVAL_SEC='10',REVISION_JITTER_SEC='0.5',
                 BASE_SEED='2026',REVISION_OFFSETS='1',REVISION_MODE=mode,REVISION_PRECISION=precision,
                 REVISION_BEHAVIOR_SEED=str(behavior_seed),REVISION_SOURCE_CLOCK='planned',REVISION_FENCE_EVERY='1',BOOTSTRAP='unused')
        fake=types.ModuleType('confluent_kafka');fake.Producer=lambda _:object()
        import sys
        with patch.dict(os.environ,env),patch.dict(sys.modules,{'confluent_kafka':fake}), \
             patch.object(rs,'upstream_scope',return_value=(TAG,work,topics)),patch.object(rs,'send_ack',side_effect=ack), \
             patch.object(rs.time,'sleep'):
            rs.run_source(eg.make_event,eg.mixed_risk_state,eg.stable_seed,GENERATORS)
        source=json.loads((work/'source.json').read_text())
        assert source['pass_']
        for k in topics: assert [r['value'] for r in source['markers' if k=='progress' else k]]==records[topics[k]]
        return source


class WorkloadTests(unittest.TestCase):
    def test_integer_legacy_compatibility(self):
        rng=random.Random(42)
        for step in range(48):
            scenario,s=eg.mixed_risk_state(step,rng)
            row=eg.make_event('user_1',s,scenario,step)
            self.assertEqual([row[k] for k in FIELDS],[eg.clamp(s[k]) for k in FIELDS])
            self.assertTrue(all(type(row[k]) is int for k in FIELDS))

    def test_continuous_source_precision(self):
        state=eg.baseline_state(random.Random(42));state.update(craving=8.625,stress=7.125,motivation=2.375,self_efficacy=3.625)
        row=eg.make_event('user_1',state,'test',0,precision='continuous')
        self.assertEqual([row[k] for k in FIELDS],[state[k] for k in FIELDS])
        for bad in (True,float('nan'),float('inf')):
            with self.assertRaises(ValueError):eg.make_event('user_1',{**state,'stress':bad},'test',0,precision='continuous')

    def test_ddl_scope(self):
        cfg=json.loads((ROOT/'ksqldb/ksql_config.json').read_text())
        old,_,_=build_revision_sql(cfg,TAG);new,_,_=build_revision_sql(cfg,TAG,'continuous')
        for k in FIELDS:
            self.assertIn('  '+k+' INT,',old);self.assertIn('  '+k+' DOUBLE,',new)
            new=new.replace('  '+k+' DOUBLE,','  '+k+' INT,')
        self.assertEqual(old,new)
        self.assertNotIn('DROP TABLE',new)

    def test_fractional_aggregate_and_release(self):
        f=Fixture(config=CONTINUOUS);f.add(raw('user_1',0,BASE,craving=8.625,stress=7.125,motivation=2.375,self_efficacy=3.625))
        f.add(raw('user_1',1,BASE+5000,craving=8.75,stress=7.5,motivation=2.25,self_efficacy=3.25))
        groups={}
        for row in f.engine.raw['user_1']:
            for k in membership_keys(row[2],25000,5000):groups.setdefault(k,[]).append(row)
        independent=expected_windows(f.engine.raw['user_1'])
        self.assertFalse(compare_windows(independent,{k:aggregate_members(k,v) for k,v in groups.items()}))
        both=next(v for v in independent.values() if v['event_count']==2)
        self.assertEqual((both['craving_max'],both['stress_max'],both['motivation_min'],both['self_efficacy_min']),(8.75,7.5,2.25,3.25))
        self.assertEqual(both['craving_avg'],8.6875)
        f.marker('user_1',True);f.fold('user_1');self.assertEqual(f.release(),1);self.assertTrue(f.engine.complete())

    def test_nonfinite_and_non_numeric_rejected(self):
        for bad in (True,'7.5',-0.1,10.01):
            f=Fixture(config=CONTINUOUS)
            with self.assertRaises(ValueError):f.add(raw('user_1',0,BASE,stress=bad))
        with self.assertRaises(ValueError):Fixture().add(raw('user_1',0,BASE,stress=7.5))
        # JSON non-finite constants can reach an untrusted consumer even though
        # the trusted producer's canonical() already rejects them.
        for bad in (float('nan'),float('inf')):
            f=Fixture(config=CONTINUOUS);payload=json.dumps(raw('user_1',0,BASE,stress=bad)).encode()
            with self.assertRaises(ValueError):f.engine.on_raw(0,0,b'user_1',payload)

    def test_heterogeneous_sustained_episodes(self):
        a=rs.sustained_plan(48,random.Random(42),GENERATORS)
        self.assertEqual(a,rs.sustained_plan(48,random.Random(42),GENERATORS))
        self.assertNotEqual(a,rs.sustained_plan(48,random.Random(43),GENERATORS))
        self.assertEqual(set(s for s,_ in a),set(GENERATORS))
        self.assertTrue(all(0<=v[k]<=10 for _,v in a for k in FIELDS))
        self.assertTrue(any(v['receptivity']==0 for _,v in a))
        lengths=[];last=None
        for scenario,_ in a:
            if scenario!=last:lengths.append([scenario,0]);last=scenario
            lengths[-1][1]+=1
        for scenario,n in lengths[:-1]:
            self.assertTrue((4<=n<=7) if scenario=='baseline' else (6<=n<=10))

    def test_actual_source_precision_pair_fake_transport(self):
        for mode in ('mixed_risk','sustained_risk'):
            a=fake_source(mode,'integer');b=fake_source(mode,'continuous')
            result=verify_precision_pair(a,b)
            self.assertEqual(result['raw_rows'],144);self.assertGreater(result['changed_rows'],0)
            self.assertEqual(len(a['markers']),147)
            bad=copy.deepcopy(b);bad['raw'][0]['value']['stress']=10.0
            with self.assertRaises(ValueError):verify_precision_pair(a,bad)
            bad=copy.deepcopy(b);bad['raw'][0]['value']['receptivity']=1-bad['raw'][0]['value']['receptivity']
            with self.assertRaises(ValueError):verify_precision_pair(a,bad)
            bad=copy.deepcopy(b);bad['latent_trajectory_sha256']='bad'
            with self.assertRaises(ValueError):verify_precision_pair(a,bad)

    def test_workload_matrix(self):
        a=argparse.Namespace(suite='workload',loads=[18],users=18,seeds=[42,43,44],schedule_seed=2026,
            bootstrap='localhost:9092',ksql_url='http://localhost:8088',mode='coverage',steps=48,interval=10,
            jitter=.5,synchronized=False,warmup=1,timeout=300)
        rows=plan(a);self.assertEqual(len(rows),12)
        self.assertEqual(Counter(x['profile'] for x in rows),{f'{m}_{p}':3 for m in ('mixed_risk','sustained_risk') for p in ('integer','continuous')})
        for row in rows:
            args=row['command'];self.assertEqual(args[args.index('--seed')+1],'2026');self.assertEqual(args[args.index('--behavior-seed')+1],str(row['seed']))
            self.assertEqual(args[args.index('--publication-policy')+1],'all_matched_windows')

    def test_synthetic_sustained_end_to_end_semantic_fold(self):
        source=fake_source('sustained_risk','continuous',users=9)
        users=tuple('user_'+str(i+1) for i in range(9));f=Fixture(users,config=CONTINUOUS)
        for r in source['raw']:f.add(r['value'])
        for u in users:f.marker(u,True);f.fold(u)
        self.assertEqual(f.release(),9);self.assertTrue(f.engine.complete())
        self.assertEqual(f.engine.confirmed_memberships,9*48*5)
        self.assertTrue(all(not v for v in f.engine.members.values()))
        cf=first_seen_comparison(f.engine.report(),CONFIG)
        self.assertTrue(all(t['member_steps'] and t['member_scenarios'] for t in cf['latest_eligible_triples']))
        self.assertEqual(sum(f.engine.report()['window_outcomes'].values()),len(f.engine.ledger))

if __name__=='__main__':unittest.main()
