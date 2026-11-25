#!/usr/bin/env python3
import unittest
from p0_kafka_disorder_compare import case_order, test_values, raw_event, rule_sets_from_oracle, metrics, STEPS
from p0_closed_run_audit import expected_windows
import json
from pathlib import Path

CFG=json.loads((Path(__file__).resolve().parents[1]/'rule_engine'/'config.json').read_text())

class TestP0Disorder(unittest.TestCase):
    def test_orders_are_permutations(self):
        for case in ('ordered','adjacent','beyond_grace'):
            self.assertEqual(sorted(case_order(case)),list(range(STEPS)))
        self.assertEqual(case_order('beyond_grace')[-1],2)
    def test_oracle_contains_both_trajectory_classes(self):
        run='test_run';user='test_user';base=1800000000000
        raw=[(0,i,raw_event(run,user,base,i)) for i in range(STEPS)]
        windows=expected_windows(raw)
        output, rows = rule_sets_from_oracle(windows,CFG)
        self.assertGreaterEqual(len(output['R2']),1)
        self.assertGreaterEqual(len(output['R3']),1)
        self.assertGreater(len(rows),0)
    def test_metrics(self):
        x=metrics({1,2,3},{1,2,4})
        self.assertEqual((x['tp'],x['fp'],x['fn']),(2,1,1))
        self.assertAlmostEqual(x['f1'],2/3)
    def test_case_values(self):
        self.assertEqual(test_values(0),(2,2))
        self.assertEqual(test_values(15),(9,3))

if __name__ == '__main__':
    unittest.main(verbosity=2)
