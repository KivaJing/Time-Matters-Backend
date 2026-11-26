#!/usr/bin/env python3
"""Unit/contract tests for P1-T04A offline empirical service-time model."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parent))
import p1_scheduler_baseline as b
import p1_t04a_calibrated_routing as t


class TestT04A(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = Path(__file__).resolve().parents[1]
        cls.source = cls.root/'llm_reasoner/reasoning_scheduler.py'
        score, cls.prov = b.load_project_score(cls.source)
        route, _ = t.load_route(cls.source)
        cls.score = staticmethod(score)
        cls.route = staticmethod(route)
        cls.inputs = b.generate_events(n=60, users=12, rate_per_sec=4, seed=77)
        cls.conf = b.get_compose_config(cls.root/'docker-compose.yml')
        cls.caps = t.compose_fast_config(cls.root/'docker-compose.yml')
        cls.settings = {'coalesce_ms':100., 'max_pending':256,'max_per_user':5,
                        'medium_threshold':64, 'filter_medium':True,'drop_low':True,
                        'cooldown_ms':1000., 'full_workers':2, 'fast_llm_workers':3,
                        'full_rate':3., 'fast_llm_rate':4., 'rule_based_ms':0.1}
        cls.samples = {
            ('full',1):(440.,475.,490.), ('full',2):(700.,725.,775.),
            ('fast_llm',1):(210.,225.,245.), ('fast_llm',2):(370.,383.,395.),
            ('fast_llm',3):(478.,495.,517.)}

    def test_routes_from_production_source(self):
        e = {'semantic_type':'COMBINED_RELAPSE_RISK','severity':'VERY_HIGH','evidence':{}}
        self.assertEqual(self.route(e, self.score(e,0)), 'llm')
        e['semantic_type']='RISING_STRESS_TRAJECTORY';e['severity']='MEDIUM'
        self.assertEqual(self.route(e, self.score(e,0)), 'rule_based')
        e['semantic_type']='LOW_SELF_EFFICACY';e['severity']='LOW'
        self.assertEqual(self.route(e, self.score(e,0)), 'drop')

    def test_concurrency_compose(self):
        self.assertEqual(self.caps['full_workers'],2)
        self.assertEqual(self.caps['fast_workers'],3)
        self.assertEqual(self.caps['full_rate'],3)
        self.assertEqual(self.caps['fast_rate'],4)

    def test_fixed_sampling(self):
        a=t.deterministic_duration('abc','fast_llm',3,self.samples)
        self.assertEqual(a,t.deterministic_duration('abc','fast_llm',3,self.samples))
        self.assertIn(a,self.samples['fast_llm',3])
        with self.assertRaises(ValueError):
            t.deterministic_duration('abc','full',3,self.samples)

    def test_conservation_all_policies(self):
        for p in t.POLICIES:
            r=t.run_model(self.inputs,p,self.settings,self.samples,self.score,self.route)
            self.assertEqual(sum(r['statuses'].values()),len(self.inputs))
            self.assertEqual(len(r['outcomes']),len(self.inputs))
            self.assertTrue(r['accounted_for'])

    def test_replay_identical(self):
        x=t.run_model(self.inputs,'hybrid_routing',self.settings,self.samples,self.score,self.route)
        y=t.run_model(self.inputs,'hybrid_routing',self.settings,self.samples,self.score,self.route)
        self.assertEqual(x,y)

    def test_same_input_digest(self):
        digests={t.run_model(self.inputs,p,self.settings,self.samples,self.score,self.route)['input_digest'] for p in t.POLICIES}
        self.assertEqual(len(digests),1)

    def test_route_cost_control(self):
        a=t.run_model(self.inputs,'priority_full_only',self.settings,self.samples,self.score,self.route)
        b_=t.run_model(self.inputs,'priority_fixed_routes',self.settings,self.samples,self.score,self.route)
        self.assertTrue(a['route_dispatches'].get('full',0)>0)
        self.assertEqual(set(a['route_dispatches']), {'full'})
        self.assertIn('fast_llm',b_['route_dispatches'])

    def test_capacity_never_exceeds(self):
        for p in t.POLICIES:
            r=t.run_model(self.inputs,p,self.settings,self.samples,self.score,self.route)
            self.assertLessEqual(r['peak_active']['full'],2)
            self.assertLessEqual(r['peak_active']['fast_llm'],3)

    def test_low_drop_hybrid(self):
        e=[{'event_id':'e0','run_id':'t','user_id':'u','arrival_ms':1.0,'severity':'LOW','semantic_type':'LOW_MOTIVATION','evidence':{},'service_ms':500.}]
        r=t.run_model(e,'hybrid_routing',self.settings,self.samples,self.score,self.route)
        self.assertEqual(r['statuses'],{'DROP_LOW':1})

    def test_faulty_report_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'broken.json'
            p.write_text(json.dumps({'schema': 'other','pass':True}))
            with self.assertRaises(ValueError):
                t.read_calibration({('full',1):p},self.root/'llm_reasoner/llm_reasoner.py',self.root/'llm_reasoner/fast_llm_reasoner.py')

    def test_calibration_uses_only_measured(self):
        with tempfile.TemporaryDirectory() as td:
            p=Path(td)/'report.json'
            src=self.root/'llm_reasoner/llm_reasoner.py'
            report={'schema':'p1-t03-direct-ollama-service-v1','pass':True,
                'concurrency_per_route':1,'route_order':['full'],
                'source_sha256':{'full':__import__('hashlib').sha256(src.read_bytes()).hexdigest()},
                'prompt_sha256':{'full':'fixed'},'repeats_per_route':5,
                'samples':[{'route':'full','phase':'warmup','client_wall_ms':999,'ok':True,'json_valid':True}]
                       +[{'route':'full','phase':'measure','client_wall_ms':a,'ok':True,'json_valid':True} for a in [2,3,4,5,6]]}
            p.write_text(json.dumps(report))
            vals,prov=t.read_calibration({('full',1):p},src,self.root/'llm_reasoner/fast_llm_reasoner.py')
            self.assertEqual(vals['full',1],(2.,3.,4.,5.,6.))
            self.assertEqual(prov['full_c1']['samples'],5)


if __name__=='__main__':
    unittest.main(verbosity=2)
