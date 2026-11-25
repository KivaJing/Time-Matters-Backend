#!/usr/bin/env python3
import importlib.util
import json
from pathlib import Path
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'rule_engine'))
from p0_closed_run_audit import expected_windows, compare_windows, audit_closed_run, parse_message
CFG=json.loads((ROOT/'rule_engine'/'config.json').read_text())

class TestClosedRunAudit(unittest.TestCase):
    def _data(self):
        base=1795600000000 // 5000 * 5000
        rows=[]
        for i, (cr,st,mo,se) in enumerate([(5,5,5,5),(9,9,2,2),(9,9,2,2)]):
            t=base+i*10000
            rows.append((2,i,{
                'run_id':'p0_test_archive','user_id':'u1','event_id':f'e{i}',
                'timestamp':t,'sent_at_ms':t,'craving':cr,'stress':st,
                'motivation':mo,'self_efficacy':se,'strategy_use':2,
                'receptivity':1,'is_moving':0,'in_meeting':0,
                'location_type':'test','scenario':'p0'}))
        expected=expected_windows(rows)
        from collections import defaultdict
        # Fake CHANGES with first update and final values for each window.
        updates=[]
        for i,(k,row) in enumerate(sorted(expected.items())):
            updates.append((1,i,json.dumps({"run_id":k[0],"user_id":k[1],"window_start_ms":k[2],"window_end_ms":k[3]}).encode(),json.dumps(row).encode()))
        raw=[(p,o,b'key',json.dumps(r).encode()) for p,o,r in rows]
        return raw,updates,expected

    def test_correct_snapshot(self):
        raw,updates,expected=self._data()
        report=audit_closed_run(raw,updates,'p0_test_archive',CFG,expected_raw=3)
        self.assertTrue(report['pass'],report)
        self.assertEqual(report['expected_window_count'],len(expected))
        self.assertEqual(report['remaining_pending'],0)
        self.assertGreaterEqual(report['candidate_rule_counts'].get('R1',0), 1)

    def test_parse_actual_json_key_shape(self):
        _, updates, _ = self._data()
        decoded = parse_message(updates[0][2], updates[0][3], is_ksql=True)
        self.assertIn('window_start_ms', decoded)

    def test_detects_missing_window(self):
        raw,updates,_=self._data()
        report=audit_closed_run(raw,updates[:-1],'p0_test_archive',CFG)
        self.assertFalse(report['pass'])
        self.assertGreater(report['mismatch_count'],0)

    def test_detects_stale_aggregate(self):
        raw,updates,_=self._data()
        bad=json.loads(updates[0][3]);bad['event_count']=999
        updates[0]=(updates[0][0],updates[0][1],updates[0][2],json.dumps(bad).encode())
        report=audit_closed_run(raw,updates,'p0_test_archive',CFG)
        self.assertFalse(report['pass'])

    def test_detects_wrong_raw_count(self):
        raw,updates,_=self._data()
        report=audit_closed_run(raw,updates,'p0_test_archive',CFG,expected_raw=4)
        self.assertFalse(report['pass'])
        self.assertEqual(report['error'],'WRONG_RAW_EVENT_COUNT')

    def test_reordered_windows_rule_path(self):
        from p0_guarded_eventtime import OrderedSemanticEngine
        eng=OrderedSemanticEngine(CFG)
        base=1795600000000 // 5000 * 5000
        for t,s in [(10000,7),(0,2),(5000,4)]:
            eng.on_change(dict(run_id='trajectory',user_id='u',window_start_ms=base+t,
                        window_end_ms=base+t+25000,event_count=2,
                        last_event_ts_ms=base+t+20000,craving_avg=2,stress_avg=s,
                        motivation_avg=8,self_efficacy_avg=8,craving_max=2,
                        stress_max=int(s),latest_receptivity=1))
        eng.advance_verified_watermark('trajectory','u',base+50000,proof='TEST-ONLY')
        result=eng.release()
        self.assertEqual(result[-1]['dominant_rule'],'R2')

if __name__=='__main__':
    unittest.main(verbosity=2)
