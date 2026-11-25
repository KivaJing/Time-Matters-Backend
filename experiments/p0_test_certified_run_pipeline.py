#!/usr/bin/env python3
"""P0-T01-10 offline fail-closed certification, outbox, identity checks."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'rule_engine'))
sys.path.insert(0,str(ROOT/'experiments'))

from p0_closed_run_audit import expected_windows
from p0_certified_run_pipeline import (
    CertifiedOutbox, OUTPUT_TOPIC, validate_topics, validate_audit_and_build)
from p0_check_certified_output import check_records

CONFIG=json.loads((ROOT/'rule_engine'/'config.json').read_text())
RUN='p0_cert_test_4'
USER='p0_cert_user'
BASE=1795600000000//5000*5000


def fixture():
    rows=[]
    input_values=[(5,5,5,5),(8,8,3,3),(9,9,2,2),(8,8,2,2)]
    for i,(cr,st,mo,se) in enumerate(input_values):
        ts=BASE+i*10000
        row=dict(run_id=RUN,user_id=USER,event_id=f'{RUN}-{i}',timestamp=ts,
                 sent_at_ms=ts,craving=cr,stress=st,motivation=mo,
                 self_efficacy=se,strategy_use=3,receptivity=1,is_moving=0,
                 in_meeting=0,location_type='p0_test',scenario='certification_unit')
        rows.append((0,i,b'p0_cert_user',json.dumps(row).encode()))
    exp=expected_windows([(p,o,json.loads(v)) for p,o,k,v in rows])
    changes=[]
    for i,(key,window) in enumerate(sorted(exp.items())):
        k=json.dumps({'RUN_ID':key[0],'USER_ID':key[1],
                      'WINDOW_START_MS':key[2],'WINDOW_END_MS':key[3]}).encode()
        changes.append((0,i,k,json.dumps(window).encode()))
    return rows,changes


class Tests(unittest.TestCase):
    def audit(self,raw,changes,expected=4):
        return validate_audit_and_build(raw,changes,RUN,CONFIG,expected_raw=expected)

    def test_valid_certified_deterministic_and_lineage(self):
        raw,changes=fixture()
        report,events,cert=self.audit(raw,changes)
        self.assertTrue(report['pass'],report)
        self.assertEqual(report['mismatch_count'],0)
        self.assertEqual(report['eval_stats']['unresolved'],0)
        self.assertTrue(any(e['rule_id']=='R1' for e in events),events)
        self.assertTrue(all(e['certificate_id']==cert and e['source_window_id']
                            and e['_p0_isolated_pilot'] for e in events))
        report2,events2,cert2=self.audit(raw,changes)
        self.assertEqual(cert,cert2)
        self.assertEqual(events,events2)
        self.assertEqual(report['evaluated_finalized_windows'],
                         report2['evaluated_finalized_windows'])
        print('PASS: certified snapshots yield deterministic R1 semantics + lineage')

    def test_fail_closed_missing_latest_window(self):
        raw,changes=fixture()
        report,events,cert=self.audit(raw,changes[:-1])
        self.assertFalse(report['pass'])
        self.assertTrue(report['mismatch_count']>0)
        self.assertEqual(events,[])
        self.assertIsNone(cert)
        print('PASS: missing final window blocks publication')

    def test_fail_closed_wrong_aggregate(self):
        raw,changes=fixture()
        p,o,k,v=changes[0]
        corrupted=json.loads(v); corrupted['event_count']=100
        changes[0]=(p,o,k,json.dumps(corrupted).encode())
        report,events,cert=self.audit(raw,changes)
        self.assertFalse(report['pass'])
        self.assertFalse(events)
        print('PASS: stale/incorrect aggregation blocks publication')

    def test_fail_closed_wrong_count_and_duplicate_raw(self):
        raw,changes=fixture()
        r,e,_=self.audit(raw,changes,expected=5)
        self.assertFalse(r['pass']);self.assertFalse(e)
        dup=list(raw)
        part,off,key,val=dup[-1]
        dup.append((part,off+1,key,val))
        with self.assertRaises(ValueError):
            self.audit(dup,changes,expected=5)
        print('PASS: wrong raw count and duplicate event IDs rejected')

    def test_kafka_output_verification_allows_same_id_replay_only(self):
        raw,changes=fixture()
        report,events,cert=self.audit(raw,changes)
        expected={e['semantic_event_id']:json.dumps(e,sort_keys=True,
                            ensure_ascii=False,separators=(',',':')) for e in events}
        rows=[(0,i,None,json.dumps(e).encode()) for i,e in enumerate(events)]
        good=check_records(rows+[rows[0]],RUN,cert,expected)
        self.assertTrue(good['pass'],good)
        self.assertEqual(len(good['duplicate_physical_ids']),1)
        corrupted=dict(events[0]);corrupted['severity']='WRONG'
        rows.append((0,len(rows),None,json.dumps(corrupted).encode()))
        bad=check_records(rows,RUN,cert,expected)
        self.assertFalse(bad['pass'])
        print('PASS: Kafka verification accepts identical replay IDs but rejects changed payloads')

    def test_topic_safety(self):
        validate_topics('raw_state_events_p0','risk_windows_p0_changes_min1')
        validate_topics('p0_safe_raw','p0_safe_changes')
        with self.assertRaises(ValueError):
            validate_topics('raw_state_events','risk_windows_p0_changes_min1')
        with self.assertRaises(ValueError):
            validate_topics('raw_state_events_p0','risk_windows')
        with self.assertRaises(ValueError):
            validate_topics('raw_state_events_p0','risk_windows_p0_changes_min1','semantic_events')
        print('PASS: production topic names rejected')

    def test_sqlite_outbox_resume_reject_changed_input(self):
        raw,changes=fixture()
        report,events,cert=self.audit(raw,changes)
        with tempfile.TemporaryDirectory() as directory:
            db_path=Path(directory)/'outbox.sqlite'
            store=CertifiedOutbox(db_path)
            store.prepare(RUN,cert,events)
            self.assertEqual(len(store.pending(RUN)),len(events))
            first=events[0]['semantic_event_id']
            store.mark_sent(first)
            store.close()
            store=CertifiedOutbox(db_path)
            store.prepare(RUN,cert,events)
            self.assertEqual(len(store.pending(RUN)),len(events)-1)
            with self.assertRaises(RuntimeError):
                store.prepare(RUN,'corrupted-input-identity',events)
            with self.assertRaises(RuntimeError):
                changed=[dict(e) for e in events]
                changed[0]['severity']='WRONG'
                store.prepare(RUN,cert,changed)
            store.close()
        print('PASS: restart-safe SQLite outbox, no new IDs on replay; altered run rejected')


if __name__=='__main__':
    unittest.main(verbosity=2)
