#!/usr/bin/env python3
"""T12-C offline regression. Never connects to Kafka."""
from __future__ import annotations
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
sys.path.insert(0,str(ROOT/'rule_engine'))
from p0_certified_run_pipeline import CertifiedOutbox
from p0_t12c_ack_crash_recovery import (check_fault_expectation,
    guard_run,expected_from_store)
from p0_check_certified_output import check_records
from p0_certified_run_pipeline import canonical

RUN='p0_sealed_t12_offline_test'
CERT='trusted-cert-test'


def events():
    return [dict(run_id=RUN,user_id='p0_sealed_user_t12_offline_test',
       certificate_id=CERT,semantic_event_id=f'event{i}',rule_id='R1',
       source_window_id=f'window{i}',_p0_isolated_pilot=True)
        for i in range(5)]


def rows(evs):
    return [(0,i,None,canonical(e)) for i,e in enumerate(evs)]


class Tests(unittest.TestCase):
    def test_test_run_guard(self):
        guard_run(RUN)
        for bad in ('prod_x','p0_live_abc','p0_sealed_t12_split_abc'):
            with self.assertRaises(ValueError):
                guard_run(bad)

    def test_prepared_outbox_is_durable_and_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            name=Path(tmp)/'outbox.sqlite'
            db=CertifiedOutbox(name)
            db.prepare(RUN,CERT,events())
            cert,exp,states=expected_from_store(db,RUN)
            self.assertEqual(cert,CERT)
            self.assertEqual(len(exp),5)
            self.assertEqual(set(states.values()),{'PENDING'})
            db.close()
            db=CertifiedOutbox(name)
            db.prepare(RUN,CERT,events())
            self.assertEqual(len(db.pending(RUN)),5)
            db.close()

    def test_fault_after_ack_still_pending_then_resume(self):
        with tempfile.TemporaryDirectory() as tmp:
            db=CertifiedOutbox(Path(tmp)/'outbox.sqlite')
            db.prepare(RUN,CERT,events())
            # Kafka ACK is a separate system: do not call mark_sent yet.
            self.assertEqual(len(db.pending(RUN)),5)
            db.close()
            db=CertifiedOutbox(Path(tmp)/'outbox.sqlite')
            self.assertEqual(len(db.pending(RUN)),5)
            for eid,_ in db.pending(RUN):
                db.mark_sent(eid)
            self.assertEqual(len(db.pending(RUN)),0)
            db.close()

    def test_exact_replay_is_accepted_not_exactly_once(self):
        evs=events()
        snapshot=rows(evs)+[(0,5,None,canonical(evs[0]))]
        exp={e['semantic_event_id']:canonical(e).decode() for e in evs}
        r=check_fault_expectation(snapshot,RUN,CERT,exp,'event0')
        self.assertTrue(r['t12c_pass'],r)
        self.assertEqual(r['physical_records'],6)
        self.assertEqual(r['unique_ids'],5)

    def test_conflicting_payload_rejected(self):
        evs=events()
        bad=copy.deepcopy(evs[0]); bad['rule_id']='R5'
        snapshot=rows(evs)+[(0,5,None,canonical(bad))]
        exp={e['semantic_event_id']:canonical(e).decode() for e in evs}
        r=check_fault_expectation(snapshot,RUN,CERT,exp,'event0')
        self.assertFalse(r['t12c_pass'])
        self.assertEqual(r['conflicting_payload_ids'],['event0'])

    def test_other_duplicate_pattern_is_rejected(self):
        evs=events()
        snapshot=rows(evs)+[(0,5,None,canonical(evs[1]))]
        exp={e['semantic_event_id']:canonical(e).decode() for e in evs}
        r=check_fault_expectation(snapshot,RUN,CERT,exp,'event0')
        self.assertFalse(r['t12c_pass'])

    def test_missing_event_is_rejected(self):
        evs=events()
        exp={e['semantic_event_id']:canonical(e).decode() for e in evs}
        r=check_fault_expectation(rows(evs[:-1]),RUN,CERT,exp,'event0')
        self.assertFalse(r['t12c_pass'])
        self.assertEqual(r['missing_ids'],['event4'])

    def test_changed_certificate_rejected_by_sqlite(self):
        with tempfile.TemporaryDirectory() as tmp:
            db=CertifiedOutbox(Path(tmp)/'outbox.sqlite')
            db.prepare(RUN,CERT,events())
            with self.assertRaisesRegex(RuntimeError,'different input'):
                db.prepare(RUN,'new-cert',events())
            db.close()

if __name__=='__main__':
    unittest.main(verbosity=2)
