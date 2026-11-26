#!/usr/bin/env python3
"""P1-T02 deterministic baseline harness regression tests (stdlib only)."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from p1_scheduler_baseline import (
    DEFAULTS, coalesce_common, dataset_digest, generate_events,
    get_compose_config, load_project_score, run_suite, simulate,
    validate_events,
)


class BaselineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.base = Path(__file__).resolve().parents[1]
        cls.scheduler = (cls.base / 'llm_reasoner/reasoning_scheduler.py')
        cls.compose = (cls.base / 'docker-compose.yml')
        scorer, cls.info = load_project_score(cls.scheduler)
        cls.score = staticmethod(scorer)
        cls.cfg = get_compose_config(cls.compose)

    def test_compose_values_are_not_source_defaults(self):
        self.assertEqual(self.cfg['COALESCE_SEC'], .1)
        self.assertEqual(self.cfg['MAX_WORKERS'], 2)
        self.assertEqual(self.cfg['MAX_LLM_REQUESTS_PER_SEC'], 3.)
        self.assertEqual(self.cfg['MAX_REQUEST_AGE_MS'], 5000)
        self.assertEqual(self.cfg['MAX_PENDING_PER_USER'], 5)

    def test_exact_score_extract(self):
        self.assertEqual(len(self.info['scheduler_source_sha256']), 64)
        self.assertTrue(self.info['score_function_lines'][0] > 0)
        a = {'semantic_type': 'ELEVATED_CRAVING', 'severity': 'HIGH',
             'evidence': {'craving_avg': 7, 'stress_avg': 6}}
        self.assertGreater(self.score(a, waiting_sec=1), self.score(a, waiting_sec=0))

    def test_generation_is_repeatable(self):
        a = generate_events(n=30, seed=20)
        b = generate_events(n=30, seed=20)
        c = generate_events(n=30, seed=21)
        self.assertEqual(dataset_digest(a), dataset_digest(b))
        self.assertNotEqual(dataset_digest(a), dataset_digest(c))

    def test_common_coalesce_latest_wins(self):
        e = generate_events(n=2, seed=20)
        e[0].update({'arrival_ms': 10, 'user_id': 'u', 'semantic_type': 'ELEVATED_STRESS', 'severity': 'HIGH'})
        e[1].update({'arrival_ms': 20, 'user_id': 'u', 'semantic_type': 'ELEVATED_STRESS', 'severity': 'HIGH'})
        prepared, statuses = coalesce_common(e, 100)
        self.assertEqual(len(prepared), 1)
        self.assertEqual(prepared[0]['event_id'], e[1]['event_id'])
        self.assertEqual(prepared[0]['ready_ms'], 120)
        self.assertEqual(statuses[e[0]['event_id']], 'COALESCED')

    def test_conservation_all_policies(self):
        ev = generate_events(n=100, seed=41)
        result = run_suite(ev, self.cfg, self.score)
        for p, r in result.items():
            self.assertTrue(r['accounted_for'], p)
            self.assertEqual(sum(r['statuses'].values()), len(ev))
            self.assertEqual(len(r['outcomes']), len(ev))
            self.assertEqual(r['input_digest'], dataset_digest(ev))

    def test_hybrid_drops_low(self):
        ev = generate_events(n=10, seed=41)
        for i, e in enumerate(ev):
            e.update({'arrival_ms': i*1100, 'severity': 'LOW', 'user_id': str(i)})
        h = simulate(ev, 'hybrid_admission', self.cfg, self.score)
        f = simulate(ev, 'fifo', self.cfg, self.score)
        self.assertEqual(h['statuses']['DROP_LOW'], 10)
        self.assertEqual(h['dispatched'], 0)
        self.assertEqual(f['completed_on_time'], 10)

    def test_priority_changes_dispatch_order(self):
        ev = generate_events(n=3, seed=8, service_ms=50, service_jitter_ms=0)
        for i, e in enumerate(ev):
            e.update({'arrival_ms': 0, 'user_id': f'u{i}', 'semantic_type': 'ELEVATED_STRESS',
                      'severity': ('LOW', 'MEDIUM', 'VERY_HIGH')[i]})
        a = simulate(ev, 'fifo', self.cfg, self.score, coalesce_ms=0, workers=1, admission_rate=100)
        b = simulate(ev, 'priority_only', self.cfg, self.score, coalesce_ms=0, workers=1, admission_rate=100)
        self.assertEqual(a['dispatch_sequence_first_15'][0], ev[0]['event_id'])
        self.assertEqual(b['dispatch_sequence_first_15'][0], ev[2]['event_id'])

    def test_incomplete_or_duplicate_input_rejected(self):
        e = generate_events(n=1)
        with self.assertRaises(ValueError):
            validate_events(e + e)
        with self.assertRaises(ValueError):
            validate_events([{'event_id': 'x'}])

    def test_suite_repeatable(self):
        e = generate_events(n=70, seed=42)
        a = run_suite(e, self.cfg, self.score)
        b = run_suite(e, self.cfg, self.score)
        self.assertEqual(a, b)


if __name__ == '__main__':
    unittest.main(verbosity=2)
