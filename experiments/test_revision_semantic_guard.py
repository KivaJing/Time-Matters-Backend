#!/usr/bin/env python3
"""Exercise actual reasoner/intervention functions with fake transport, optionally
replay exact historical model responses. No broker or new model calls."""
import argparse
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from test_revision_runtime import load_service, event
from revision_guard_evaluation import load_frozen, comparison
from revision_decision_quality import grade
from revision_runtime import SEMANTIC_CATEGORIES

FAST = 'llm_reasoner/fast_llm_reasoner.py'
FULL = 'llm_reasoner/llm_reasoner.py'

class GuardTests(unittest.TestCase):
    def test_all_known_categories(self):
        for semantic, allowed in SEMANTIC_CATEGORIES.items():
            for path, raw in [(FAST,'{"urgency":85,"intervention_type":"none"}'),
                              (FULL,'{"urgency":85,"decision":"INTERVENE","confidence":0.8}')]:
                mod, calls = load_service(path,raw)
                out, status = mod.process_request_event(dict(event(),semantic_type=semantic))
                self.assertEqual(status,'ok'); self.assertEqual(len(calls),1)
                self.assertEqual(out['decision'],'INTERVENE')
                self.assertEqual(out['urgency'],85)
                self.assertTrue(set(out['intervention_type'].split(', ')) <= set(allowed))
                self.assertNotEqual(out['intervention_type'],'none')
                self.assertEqual(out['model_output_audit']['raw_model_response'],raw)
    def test_r0_and_low_receptivity(self):
        for sem in ('LOW_RECEPTIVITY_CONTEXT','ELEVATED_STRESS'):
            mod,_ = load_service(FAST,'{"urgency":90,"intervention_type":"craving_coping"}')
            e = dict(event(), semantic_type=sem); e['evidence']['latest_receptivity']=0
            out,status = mod.process_request_event(e)
            self.assertEqual((out['decision'],out['intervention_type']),('SUPPRESS','none'))
            self.assertLessEqual(out['urgency'],20)
    def test_invalid_schema_never_delivered(self):
        for raw in ('[]','{"urgency":90,"urgency":70,"intervention_type":"stress_regulation"}',
                    '{"urgency":90,"intervention_type":"bad"}','{"urgency":NaN,"intervention_type":"none"}'):
            mod,_ = load_service(FAST,raw); out,status=mod.process_request_event(event())
            self.assertEqual(status,'fallback'); self.assertEqual(out['decision'],'MONITOR')
            self.assertTrue(out['model_output_audit']['semantic_guard']['schema_rejected'])
            self.assertEqual(out['model_output_audit']['raw_model_response'],raw)
    def test_unknown_type_and_inconsistent_urgency(self):
        for semantic,u in [('UNKNOWN',90),('ELEVATED_STRESS',45)]:
            mod,_=load_service(FULL,json.dumps(dict(urgency=u,decision='INTERVENE',confidence=.7)))
            out,status=mod.process_request_event(dict(event(),semantic_type=semantic))
            self.assertEqual(out['decision'],'MONITOR');self.assertEqual(out['intervention_type'],'none')
    def test_valid_choice_preserved(self):
        mod,_=load_service(FAST,'{"urgency":80,"intervention_type":"stress_regulation"}')
        out,status=mod.process_request_event(event())
        self.assertFalse(out['model_output_audit']['semantic_guard']['changed'])
        self.assertEqual(out['urgency'],80)
    def test_backend_templates_and_invalid_category(self):
        mod,_=load_service('intervention/intervention_engine.py')
        e=dict(event(), decision='INTERVENE', urgency=80, intervention_type='stress_regulation')
        with patch.object(mod,'get_user_state',return_value={}):
            good=mod.decide_action(e)
            bad=mod.decide_action(dict(e,intervention_type='craving_coping'))
            missing=mod.decide_action(dict(e,intervention_type='none'))
            craving=mod.decide_action(dict(e,semantic_type='ELEVATED_CRAVING',intervention_type='craving_coping'))
            moving=mod.decide_action(dict(e,evidence=dict(e['evidence'],latest_in_meeting=1)))
        self.assertEqual(good['action'],'SEND_COPING_MESSAGE')
        self.assertEqual(craving['action'],'SEND_COPING_MESSAGE')
        self.assertNotEqual(good['message'],craving['message'])
        self.assertEqual(bad['action'],'MONITOR_ONLY');self.assertEqual(missing['action'],'MONITOR_ONLY')
        self.assertEqual(moving['action'],'SUPPRESS_INTERVENTION')


def archived_replay(path):
    plan,baseline=load_frozen(path)
    cases={c['case_id']:c for c in plan['cases']}; current=[]
    for r in baseline:
        if r['role']=='rule':
            current.append(r); continue  # unchanged scheduler baseline, not a new invocation
        c=cases[r['case_id']]; old=r['output']['model_output_audit']
        mod,_=load_service(FAST if r['role']=='fast' else FULL,old['raw_model_response'])
        out,status=mod.process_request_event(c['event'])
        g=out['model_output_audit']['semantic_guard']
        # Historical legacy-normalized decision is identical before applying guard.
        for k in ('decision','urgency','intervention_type'):
            if g['before'][k]!=r['output'][k]: raise AssertionError((r['case_id'],r['role'],k))
        current.append(dict(r,output=out,status=status,grade=grade(out,c['reference'])))
    result=comparison(plan,baseline,current)
    print('ARCHIVED_RAW_RESPONSE_REPLAY_300',json.dumps(result,sort_keys=True),flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--archive',type=Path);a=p.parse_args()
    r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(GuardTests))
    if not r.wasSuccessful(): raise SystemExit(1)
    if a.archive: archived_replay(a.archive)
