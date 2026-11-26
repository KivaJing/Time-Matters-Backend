#!/usr/bin/env python3
"""Offline ablation harness tests; does not connect to Kafka or Docker."""
import copy
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import p1_scheduler_baseline as p1
import p1_t02c_admission_ablation as a

ROOT = pathlib.Path(__file__).resolve().parents[1]

class Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cfg = p1.get_compose_config(ROOT / "docker-compose.yml")
        score, _ = p1.load_project_score(ROOT / "llm_reasoner" / "reasoning_scheduler.py")
        cls.score = staticmethod(score)
        cls.events = p1.generate_events(240,30,3,41)

    def test_policy_config_is_copy(self):
        orig = copy.deepcopy(self.cfg)
        a.scenario_config("hybrid_without_low_drop", self.cfg)
        self.assertEqual(self.cfg,orig)

    def test_unknown_scenario_rejected(self):
        with self.assertRaises(ValueError):
            a.scenario_config("unknown", self.cfg)

    def test_equivalence_without_both_filters(self):
        m = a.evaluate_workload(self.events, self.cfg, self.score)
        self.assertEqual(m["priority_only"],m["hybrid_without_both"])

    def test_full_matches_unchanged_hybrid(self):
        m = a.evaluate_workload(self.events, self.cfg, self.score)
        result = p1.simulate(self.events,"hybrid_admission",self.cfg,self.score)
        self.assertEqual(m["hybrid_full"], a.summary_metrics(result))

    def test_all_conserved(self):
        m = a.evaluate_workload(self.events,self.cfg,self.score)
        self.assertTrue(all(v["accounted_for"] for v in m.values()))
        for result in m.values():
            self.assertEqual(sum(result["statuses"].values()), 240)

    def test_current_workload_not_medium_pressure(self):
        m = a.evaluate_workload(self.events,self.cfg,self.score)
        self.assertTrue(all(v["peak_waiting"] < self.cfg["DROP_MEDIUM_WHEN_PENDING_GE"] for v in m.values()))

    def test_hybrid_drop_low_disabled(self):
        m = a.evaluate_workload(self.events,self.cfg,self.score)
        self.assertGreater(m["hybrid_full"]["statuses"].get("DROP_LOW",0),0)
        self.assertEqual(m["hybrid_without_low_drop"]["statuses"].get("DROP_LOW",0),0)

if __name__ == "__main__":
    unittest.main(verbosity=2)
