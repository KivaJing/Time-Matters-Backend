#!/usr/bin/env python3
"""Offline regression of producer-owned completion marker and sealed archive gate."""
import json
from pathlib import Path
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
sys.path.insert(0,str(ROOT/'rule_engine'))
from p0_run_completion_protocol import (RAW_TOPIC,MARKER_TOPIC,record_proof,
          build_marker,verify_marker,assert_one_marker,canonical)
from p0_certify_sealed_run import validate_and_prepare
from p0_closed_run_audit import expected_windows

RUN='p0_sealed_test_123'
USER='p0_sealed_user_test_123'
BASE=1795600000000//5000*5000
CFG=json.loads((ROOT/'rule_engine'/'config.json').read_text())


def fixture():
    source=[]
    values=[(5,5,5,5),(8,8,3,3),(9,9,2,2),(8,8,2,2)]
    for i,(cr,st,mo,se) in enumerate(values):
        event={'run_id':RUN,'user_id':USER,'event_id':f'{RUN}-{i}',
               'timestamp':BASE+i*5000,'sent_at_ms':BASE+i*5000,
               'craving':cr,'stress':st,'motivation':mo,'self_efficacy':se,
               'strategy_use':3,'receptivity':1,'is_moving':0,'in_meeting':0,
               'location_type':'test','scenario':'seal_unit'}
        source.append((0,i,USER.encode(),canonical(event)))
    proofs=[record_proof(p,o,k,v) for p,o,k,v in source]
    marker=build_marker(RUN,USER,proofs,[f'{RUN}-{i}' for i in range(4)],
                        {0:4,1:0},{0:0,1:0},'unit-test-producer')
    raw_records=[(p,o,json.loads(v)) for p,o,k,v in source]
    expected=expected_windows(raw_records)
    changes=[]
    for j,(key,row) in enumerate(sorted(expected.items())):
        key_bytes=canonical({'RUN_ID':key[0],'USER_ID':key[1],
               'WINDOW_START_MS':key[2],'WINDOW_END_MS':key[3]})
        changes.append((0,j,key_bytes,canonical(row)))
    return source,marker,changes


class Tests(unittest.TestCase):
    def test_valid_seal_and_certification(self):
        source,marker,changes=fixture()
        proof=verify_marker(marker,source,{0:0,1:0},{0:4,1:0})
        self.assertEqual(proof['verified_record_proofs'],4)
        report,events,cert,seal=validate_and_prepare(source,{0:0,1:0},{0:4,1:0},
            [(0,0,RUN.encode(),canonical(marker))],RUN,changes,CFG)
        self.assertTrue(report['pass'],report)
        self.assertEqual(cert,report['certificate_id'])
        self.assertGreater(len(events),0)
        self.assertTrue(all(e['run_completion_marker_id']==marker['marker_id'] for e in events))
        self.assertTrue(all(e['certificate_id']==cert for e in events))
        self.assertTrue(all(e['certification_mode']=='PRODUCER_SEALED_ARCHIVE_VERIFIED' for e in events))
        report2,events2,cert2,_=validate_and_prepare(source,{0:0,1:0},{0:4,1:0},
            [(0,0,RUN.encode(),canonical(marker))],RUN,changes,CFG)
        self.assertEqual((cert,events),(cert2,events2))
        print('PASS: producer marker + full archive audit + stable certified semantics')

    def test_wrong_source_offsets_fail(self):
        source,marker,_=fixture()
        with self.assertRaisesRegex(ValueError,'OFFSET_MOVED'):
            verify_marker(marker,source,{0:0,1:0},{0:5,1:0})
        print('PASS: appends after source seal fail closed')

    def test_modified_record_bytes_fail(self):
        source,marker,_=fixture()
        source=list(source)
        p,o,k,v=source[0]
        altered=json.loads(v);altered['stress']=10
        source[0]=(p,o,k,canonical(altered))
        with self.assertRaisesRegex(ValueError,'SOURCE_BYTES'):
            verify_marker(marker,source,{0:0,1:0},{0:4,1:0})
        print('PASS: changed source content fails seal check')

    def test_missing_or_extra_source_record_fail(self):
        source,marker,_=fixture()
        with self.assertRaisesRegex(ValueError,'count'):
            verify_marker(marker,source[:-1],{0:0,1:0},{0:4,1:0})
        p,o,k,v=source[0]
        with self.assertRaisesRegex(ValueError,'count'):
            verify_marker(marker,source+[(0,5,k,v)],{0:0,1:0},{0:4,1:0})
        print('PASS: missing/extra run source events blocked')

    def test_marker_tamper_fail(self):
        source,marker,_=fixture()
        altered=dict(marker);altered['expected_raw']=5
        with self.assertRaisesRegex(ValueError,'checksum'):
            verify_marker(altered,source,{0:0,1:0},{0:4,1:0})
        print('PASS: changed marker identity rejected')

    def test_missing_duplicate_marker_fail(self):
        _,marker,_=fixture()
        rec=(0,0,RUN.encode(),canonical(marker))
        for rows in ([],[rec,rec]):
            with self.assertRaisesRegex(ValueError,'EXACTLY_ONE'):
                assert_one_marker(rows,RUN)
        self.assertEqual(assert_one_marker([rec],RUN),marker)
        print('PASS: missing/duplicate completion markers rejected')

    def test_no_seal_on_unsafe_runs(self):
        source,marker,_=fixture()
        proofs=[record_proof(*r) for r in source]
        with self.assertRaises(ValueError):
            build_marker('main_run',USER,proofs,[f'{RUN}-{i}' for i in range(4)],
                {0:4},{0:0},'test')
        with self.assertRaises(ValueError):
            build_marker(RUN,'unsafe_user',proofs,[f'{RUN}-{i}' for i in range(4)],
                {0:4},{0:0},'test')
        print('PASS: seal only issued for isolated P0 run and user')

    def test_archive_mismatch_blocks_certified_events(self):
        source,marker,changes=fixture()
        corrupted=list(changes)
        p,o,k,v=corrupted[0]
        row=json.loads(v);row['event_count']=99
        corrupted[0]=(p,o,k,canonical(row))
        report,events,cert,seal=validate_and_prepare(source,{0:0,1:0},{0:4,1:0},
            [(0,0,RUN.encode(),canonical(marker))],RUN,corrupted,CFG)
        self.assertFalse(report['pass'])
        self.assertEqual(events,[])
        self.assertIsNone(cert)
        print('PASS: valid run seal cannot bypass incorrect ksqlDB aggregates')


if __name__=='__main__':
    unittest.main(verbosity=2)
