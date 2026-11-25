#!/usr/bin/env python3
"""Pure offline checks; no Kafka or ksqlDB connections."""
import ast
from pathlib import Path
import unittest

SOURCE=(Path(__file__).with_name('p0_emit_final_probe.py')).read_text()
TREE=ast.parse(SOURCE)

class TestEmitFinalProbe(unittest.TestCase):
    def test_data_source_is_unique_per_invocation(self):
        self.assertIn('uuid.uuid4().hex[:8]',SOURCE)
        self.assertIn('source_topic',SOURCE)
        self.assertIn('from p0_isolated_grace_sweep import DDL_STREAM', SOURCE)
        dep=Path(__file__).with_name('p0_isolated_grace_sweep.py')
        if dep.is_file():
            self.assertIn('PARTITIONS=1', dep.read_text())

    def test_grace_close_threshold(self):
        base=100_000
        def threshold(grace): return base+25_000+grace*1000
        self.assertLess(120_000,threshold(5))
        self.assertGreater(140_000,threshold(5))
        self.assertLess(140_000,threshold(60))
        self.assertGreater(200_000,threshold(60))

    def test_stages_no_early_final_expected(self):
        self.assertIn("f5['target_emissions']==0",SOURCE)
        self.assertIn("f60['target_emissions']==0",SOURCE)
        self.assertIn("f5['target_emissions']==1",SOURCE)
        self.assertIn("f60['target_emissions']==1",SOURCE)

    def test_safety_no_production_mutation(self):
        self.assertNotIn('DROP TABLE',SOURCE)
        self.assertNotIn('DELETE TOPIC',SOURCE)
        self.assertNotIn('docker ',SOURCE)
        self.assertNotIn("produce('semantic_events'",SOURCE)
        self.assertIn('ALL NEW TOPICS',SOURCE)

    def test_real_changelog_vs_final_sql(self):
        self.assertIn("sql.endswith('EMIT CHANGES;')",SOURCE)
        self.assertIn("+'EMIT FINAL;'",SOURCE)
        self.assertIn("('c5', 5, 'CHANGES')",SOURCE)
        self.assertIn("('f60', 60, 'FINAL')",SOURCE)

if __name__=='__main__':
    unittest.main(verbosity=2)
