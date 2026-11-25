#!/usr/bin/env python3
"""Static safety/unit checks for the isolated grace sweep; no Kafka connection."""
import ast
import pathlib
import re
import unittest

SOURCE = pathlib.Path(__file__).with_name('p0_isolated_grace_sweep.py').read_text()
tree = ast.parse(SOURCE)
STRINGS = {}
for node in tree.body:
    if isinstance(node, ast.Assign) and len(node.targets)==1 and isinstance(node.targets[0], ast.Name):
        if node.targets[0].id in ('DDL_STREAM','DDL_TABLE'):
            STRINGS[node.targets[0].id] = ast.literal_eval(node.value)

class TestIsolatedGraceSweep(unittest.TestCase):
    def test_schema_contains_correct_event_time(self):
        self.assertIn("TIMESTAMP='timestamp'", STRINGS['DDL_STREAM'])
        self.assertIn('PARTITIONS=1', STRINGS['DDL_STREAM'])

    def test_ctas_has_hop_and_grace(self):
        sql=STRINGS['DDL_TABLE'].format(table='P0_X',topic='p0_x',stream='P0_R',grace=120)
        self.assertIn('GRACE PERIOD 120 SECONDS', sql)
        self.assertIn('SIZE 25 SECONDS, ADVANCE BY 5 SECONDS',sql)
        self.assertIn('EMIT CHANGES;',sql)
        self.assertIn('HAVING COUNT(*) >= 1',sql)

    def test_no_production_table_names_or_destructive_ddl(self):
        self.assertNotIn('DROP TABLE',(STRINGS['DDL_STREAM']+STRINGS['DDL_TABLE']).upper())
        self.assertNotIn('DELETE TOPIC',(STRINGS['DDL_STREAM']+STRINGS['DDL_TABLE']).upper())
        self.assertNotIn("'semantic_events'", SOURCE)
        self.assertNotIn('risk_state_windows_new',SOURCE)

    def test_no_global_state_fence_claim(self):
        self.assertIn('NOT live watermark correctness',SOURCE)
        self.assertIn('ALL NEW TOPICS',SOURCE)

if __name__=='__main__':
    unittest.main(verbosity=2)
