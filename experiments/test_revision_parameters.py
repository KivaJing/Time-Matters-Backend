#!/usr/bin/env python3
"""Parameter contract regression; no real broker or model calls."""
import argparse
import copy
import json
import unittest
from pathlib import Path
from test_revision_upstream import BASE, TAG, CONFIG, Fixture, raw
from rule_engine.trajectory import PrefixIndex, raw_evidence, rising
from ksqldb.deploy_ksql import build_revision_sql
from revision_evaluation_matrix import plan, parameter_specs, expected_live_parameters
from revision_parameter_preflight import simulated_parameters
from revision_parameter_screen import BASE as SCREEN_BASE, profiles as screen_profiles, shifted_config
from revision_trajectory_audit import verify_trajectory
from revision_disorder_audit import audit

ROOT=Path(__file__).resolve().parents[1]

class Tests(unittest.TestCase):
    def test_threshold_points_gap(self):
        idx=PrefixIndex([(0,i,raw('user_1',i,BASE+ts,stress=x)) for i,(ts,x) in enumerate([(0,2.),(10000,2.8),(20000,3.8),(30000,5.)])])
        self.assertFalse(raw_evidence('raw',idx,BASE+20000)['R2']['matched'])
        self.assertTrue(raw_evidence('raw',idx,BASE+20000,delta=1.5)['R2']['matched'])
        self.assertTrue(raw_evidence('raw',idx,BASE+30000,points=4)['R2']['matched'])
        self.assertFalse(raw_evidence('raw',idx,BASE+30000,points=2)['R2']['matched'])
        self.assertFalse(raw_evidence('raw',idx,BASE+10000,points=3)['R2']['matched'])
        self.assertEqual(raw_evidence('raw',idx,BASE+20000,max_gap_ms=9999)['R2']['unavailable_reason'],'OBSERVATION_GAP')
        self.assertTrue(rising([3,4,5]));self.assertFalse(rising([3,3,5]))
        for kwargs in ({'delta':float('nan')},{'points':1},{'max_gap_ms':0}):
            with self.assertRaises(ValueError):raw_evidence('raw',idx,BASE+20000,**kwargs)

    def test_sql_geometry(self):
        cfg=json.loads((ROOT/'ksqldb/ksql_config.json').read_text())
        for size in (15,25,35):
            for advance in (5,10):
                sql,_,_=build_revision_sql(cfg,TAG,'continuous',20,size,advance)
                self.assertIn(f'WINDOW HOPPING (SIZE {size} SECONDS, ADVANCE BY {advance} SECONDS, GRACE PERIOD 20 SECONDS)',sql)
                self.assertIn('HAVING COUNT(*) >= 1',sql);self.assertNotIn('DROP TABLE',sql)
        with self.assertRaises(ValueError):build_revision_sql(cfg,TAG,'continuous',20,10,5)

    def test_actual_parameterized_pipeline(self):
        paired={};logical=set();delivery={}
        for name,spec in parameter_specs().items():
            with self.subTest(profile=name):
                source,up,row=simulated_parameters(spec,42)
                p=expected_live_parameters(spec);logical.add(row['disorder']['raw_signature'])
                self.assertEqual(row['trajectory']['parameters'],p)
                self.assertTrue(row['pass_']);self.assertEqual(row['semantic_count'],len(up['generated']))
                self.assertTrue(all(w['event_count']>=p['min_event_count'] for w in up['window_ledger'] if w['outcome']=='MATCH'))
                key=json.dumps(p,sort_keys=True);support=row['disorder']['window_rule_support_signature']
                self.assertEqual(paired.setdefault(key,support),support)
                order=row['disorder']['arrival_order_signature'];self.assertEqual(delivery.setdefault(spec['disorder_sec'],order),order)
                for r in source['markers']:
                    m=r['value']
                    if m['terminal']:
                        latest=max(x['value']['timestamp'] for x in source['raw'] if x['value']['user_id']==m['user_id'])
                        self.assertEqual(m['safe_time_ms'],latest+p['window_size_ms']+spec['grace_sec']*1000+1)
        self.assertEqual(len(logical),1)

    def test_invalid_engine_parameters(self):
        for changes in ({'window_size_ms':10000},{'advance_ms':15000},{'min_event_count':1},{'trajectory_mode':'raw','trajectory_delta':1.2},{'trajectory_mode':'hopping','trajectory_delta':1.5}):
            c=copy.deepcopy(CONFIG);c['confirmed_pipeline'].update(changes)
            with self.assertRaises(ValueError):Fixture(config=c)

    def test_audit_detects_wrong_geometry_or_minimum(self):
        source,up,_=simulated_parameters(parameter_specs()['window15_h0'],42)
        wrong=copy.deepcopy(up);wrong['window_size_ms']=25000
        with self.assertRaises(AssertionError):verify_trajectory(wrong)
        with self.assertRaises(AssertionError):audit(source,wrong)
        wrong=copy.deepcopy(up);wrong['min_event_count']=3
        with self.assertRaises(AssertionError):verify_trajectory(wrong)

    def test_matrix_design(self):
        a=argparse.Namespace(suite='parameters',loads=[18],users=18,seeds=[42,43,44],schedule_seed=2026,mode='sustained_risk',bootstrap='localhost:9092',ksql_url='http://localhost:8088',steps=48,interval=10,jitter=.5,warmup=1,timeout=300,synchronized=False)
        rows=plan(a);self.assertEqual(len(rows),24)
        for r in rows:
            spec=parameter_specs()[r['profile']];c=r['command']
            self.assertEqual(c[c.index('--seed')+1],'2026');self.assertEqual(c[c.index('--behavior-seed')+1],str(r['seed']))
            for k,v in spec.items():self.assertEqual(c[c.index('--'+k.replace('_','-'))+1],str(v))
        a.suite='disorder';self.assertEqual(len(plan(a)),27)

    def test_offline_design(self):
        arms=screen_profiles();self.assertEqual(len(arms),19);self.assertEqual(arms['baseline'],SCREEN_BASE)
        c=shifted_config(.5)['thresholds'];self.assertEqual(c['craving_high'],7.5);self.assertEqual(c['motivation_low'],2.5);self.assertEqual(c['combined_very_high_sum'],18.)
        self.assertEqual(shifted_config(0.),CONFIG)
        self.assertEqual(arms['downsample_2_phase_0']['stride'],2)

if __name__=='__main__':unittest.main(verbosity=2)
