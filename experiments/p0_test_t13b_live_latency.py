#!/usr/bin/env python3
"""Offline unit tests for T13-B timing math and safe opt-in behavior."""
from pathlib import Path
import subprocess
import sys
import unittest
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
from p0_t13b_live_latency import (percentile, summarize, source_to_transition_ms,
                                  make_event)

class Tests(unittest.TestCase):
    def test_percentile_interpolation(self):
        self.assertEqual(percentile([1,3,5],.5),3)
        self.assertEqual(percentile([1,3,5],.95),4.8)
    def test_percentile_empty(self):
        self.assertIsNone(percentile([], .95))
    def test_percentile_invalid_quantile(self):
        with self.assertRaises(ValueError): percentile([1],1.1)
    def test_summarize(self):
        v=summarize([1,3,5,7]); self.assertEqual(v['n'],4)
        self.assertEqual(v['p50_ms'],4); self.assertEqual(v['p95_ms'],6.7)
    def test_source_matching_by_sent_ms(self):
        src={123:{'enqueue_mono_ns':1_000_000}}
        self.assertEqual(source_to_transition_ms(11_000_000,123,src),10)
        self.assertIsNone(source_to_transition_ms(11_000_000,124,src))
    def test_backward_mono_guard(self):
        with self.assertRaisesRegex(RuntimeError,'CLOCK'):
            source_to_transition_ms(2,123,{123:{'enqueue_mono_ns':3}})
    def test_event_identity_and_timestamp(self):
        e=make_event('p0_sealed_t13b_x','p0_sealed_user_t13b_x',3,100000,123456)
        self.assertEqual(e['timestamp'],115000)
        self.assertEqual(e['sent_at_ms'],123456)
        self.assertEqual(e['logical_step'],3)
    def test_default_preview_has_no_writes(self):
        result=subprocess.run([sys.executable,str(ROOT/'experiments'/'p0_t13b_live_latency.py')],
                              capture_output=True,text=True,timeout=10)
        self.assertEqual(result.returncode,0, result.stderr)
        self.assertIn('PLAN ONLY',result.stdout)
        self.assertIn('NO Kafka semantic publication',result.stdout)
    def test_invalid_pace_fails_before_producer(self):
        result=subprocess.run([sys.executable,str(ROOT/'experiments'/'p0_t13b_live_latency.py'),
                               '--execute','--pace-sec','0.01'],
                              capture_output=True,text=True,timeout=10)
        self.assertNotEqual(result.returncode,0)
        self.assertIn('pace-sec',result.stderr)

if __name__=='__main__':
    unittest.main(verbosity=2)
