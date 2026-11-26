#!/usr/bin/env python3
"""Offline, dependency-light tests for P0-T01-13A provisional shadow."""
import sys
from pathlib import Path
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
sys.path.insert(0,str(ROOT/'rule_engine'))
from p0_t13_provisional_shadow import ProvisionalSemanticShadow

CFG={'thresholds': {'craving_high':7,'craving_very_high':8.5,
                    'stress_high':7,'stress_very_high':8.5,
                    'motivation_low':3,'motivation_very_low':2,
                    'self_efficacy_low':3,'self_efficacy_very_low':2,
                    'combined_very_high_sum':17},
     'rule_engine':{'history_window_size':5,'emit_same_state_after_sec':30}}


def row(start=0, stress=2, craving=2, count=2, run='p0_test_t13',user='u', **fields):
    o={'run_id':run,'user_id':user,'window_start_ms':start,
       'window_end_ms':start+25000,'event_count':count,
       'last_event_ts_ms':start+20000,'craving_avg':float(craving),
       'stress_avg':float(stress), 'motivation_avg':7.,
       'self_efficacy_avg':7.,'craving_max':craving,'stress_max':stress,
       'motivation_min':7,'self_efficacy_min':7,'latest_receptivity':1,
       'latest_strategy_use':2,'latest_is_moving':0,'latest_in_meeting':0,
       'latest_location_type':'home'}
    o.update(fields)
    return o


class Tests(unittest.TestCase):
    def test_new_and_same_rule_revision(self):
        sh=ProvisionalSemanticShadow(CFG)
        out=sh.on_change(0,0,row(craving=8))
        self.assertEqual(len(out),1)
        self.assertEqual(out[0]['transition'],'PROVISIONAL_NEW')
        self.assertEqual(out[0]['after_rule'],'R5')
        out2=sh.on_change(0,1,row(craving=9,count=3))
        self.assertEqual(len(out2),1)
        self.assertEqual(out2[0]['transition'],'PROVISIONAL_REVISE')
        self.assertEqual(out2[0]['after_rule'],'R5')
        self.assertEqual(out2[0]['provisional_id'],out[0]['provisional_id'])
        self.assertEqual(out2[0]['revision'],2)
        self.assertFalse(out2[0]['scheduler_eligible'])

    def test_change_can_retract(self):
        sh=ProvisionalSemanticShadow(CFG)
        sh.on_change(0,0,row(craving=9))
        out=sh.on_change(0,1,row(craving=3,count=3))
        self.assertEqual(out[0]['transition'],'PROVISIONAL_RETRACT')
        self.assertIsNone(out[0]['after_rule'])

    def test_corrected_older_window_recomputes_future_trajectory(self):
        sh=ProvisionalSemanticShadow(CFG)
        sh.on_change(0,0,row(0,stress=1))
        sh.on_change(0,1,row(5000,stress=4))
        out=sh.on_change(0,2,row(10000,stress=8))
        self.assertEqual(next(x for x in out if x['window_start_ms']==10000)['after_rule'],'R2')
        delta=sh.on_change(0,3,row(0,stress=9,count=3))
        future=next(x for x in delta if x['window_start_ms']==10000)
        self.assertEqual(future['before_rule'],'R2')
        self.assertEqual(future['after_rule'],'R6')
        self.assertEqual(future['transition'],'PROVISIONAL_REVISE')

    def test_mincount_filter_and_retraction(self):
        sh=ProvisionalSemanticShadow(CFG)
        self.assertEqual(sh.on_change(0,0,row(craving=9,count=1)),[])
        self.assertEqual(len(sh.on_change(0,1,row(craving=9,count=2))),1)
        self.assertEqual(sh.on_change(0,2,row(craving=9,count=2)),[])

    def test_exact_replay_and_conflict(self):
        sh=ProvisionalSemanticShadow(CFG)
        r=row(craving=9)
        sh.on_change(0,4,r)
        self.assertEqual(sh.on_change(0,4,r),[])
        with self.assertRaisesRegex(ValueError,'CONFLICTING'):
            sh.on_change(0,4,row(craving=8))

    def test_source_offset_regression_rejected(self):
        sh=ProvisionalSemanticShadow(CFG)
        sh.on_change(0,5,row())
        with self.assertRaisesRegex(ValueError,'REGRESSION'):
            sh.on_change(0,4,row(start=5000))

    def test_same_user_cross_partition_rejected(self):
        sh=ProvisionalSemanticShadow(CFG)
        sh.on_change(0,0,row())
        with self.assertRaisesRegex(ValueError,'CROSSES_PARTITIONS'):
            sh.on_change(1,0,row(start=5000))

    def test_no_certification_without_external_archive(self):
        sh=ProvisionalSemanticShadow(CFG)
        sh.on_change(0,0,row(craving=9))
        self.assertEqual(sh.results('p0_test_t13')['safety'].startswith('PROVISIONAL'),True)
        self.assertFalse(any(x['certified'] for x in sh.transitions))

    def test_match_and_mismatch_certified_audit(self):
        sh=ProvisionalSemanticShadow(CFG)
        sh.on_change(0,0,row(craving=9))
        expected=[{'run_id':'p0_test_t13','user_id':'u',
                   'source_window_start_ms':0,'source_window_end_ms':25000,'rule_id':'R5'}]
        self.assertTrue(sh.compare_certified_events('p0_test_t13',expected)['pass'])
        expected[0]['rule_id']='R1'
        self.assertFalse(sh.compare_certified_events('p0_test_t13',expected)['pass'])

    def test_run_user_isolation(self):
        sh=ProvisionalSemanticShadow(CFG)
        sh.on_change(0,0,row(run='p0_test_A',craving=9))
        sh.on_change(1,0,row(run='p0_test_B',craving=2))
        self.assertEqual(sh.results('p0_test_A')['active_dominant'],{'R5':1})
        self.assertEqual(sh.results('p0_test_B')['active_dominant'],{'NO_MATCH':1})


if __name__=='__main__':
    unittest.main(verbosity=2)
