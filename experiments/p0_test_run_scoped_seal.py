#!/usr/bin/env python3
"""T12-B offline fail-closed tests. No Kafka connection or writes."""
from __future__ import annotations
import copy
import json
from pathlib import Path
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
sys.path.insert(0,str(ROOT/'rule_engine'))
from p0_t12_partition_probe import make_event
from p0_test_t12_partition_boundary import fixture, CFG
from p0_run_completion_protocol import (canonical,digest,verify_marker)
from p0_run_scoped_seal import verify_run_scoped_marker
from p0_certify_run_scoped import validate_and_prepare_run_scoped
from p0_certify_sealed_run import validate_and_prepare
from p0_closed_run_audit import expected_windows

RUN='p0_sealed_t12b_offline'


def original():
    raw,marker,lo,hi=fixture(RUN,[1,1,1,1])
    windows=expected_windows([(p,o,json.loads(v)) for p,o,k,v in raw])
    changes=[]
    for i,(wkey,row) in enumerate(sorted(windows.items())):
        key=canonical({'RUN_ID':wkey[0],'USER_ID':wkey[1],
                      'WINDOW_START_MS':wkey[2], 'WINDOW_END_MS':wkey[3]})
        changes.append((0,i,key,canonical(row)))
    marker_rows=[(0,0,RUN.encode(),canonical(marker))]
    return raw,marker,lo,hi,changes,marker_rows


def append_record(raw,hi,*,same_run=False,partition=2):
    raw=list(raw)
    hi=dict(hi)
    event=json.loads(raw[0][3])
    if not same_run:
        event['run_id']='p0_sealed_t12b_unrelated'
        event['user_id']='p0_sealed_user_t12b_unrelated'
    event['event_id']=event['run_id']+f'_appended_{partition}_{hi[partition]}'
    event['timestamp']+=150_000
    key=event['user_id'].encode()
    raw.append((partition,hi[partition],key,canonical(event)))
    hi[partition]+=1
    return raw,hi


class Tests(unittest.TestCase):
    def test_baseline_v1_and_run_scoped_match_certificate_and_events(self):
        raw,marker,lo,hi,changes,markers=original()
        old,old_events,old_cert,_=validate_and_prepare(raw,lo,hi,markers,RUN,changes,CFG)
        new,new_events,new_cert,seal=validate_and_prepare_run_scoped(
            raw,lo,hi,markers,RUN,changes,CFG)
        self.assertTrue(old['pass'] and new['pass'])
        self.assertEqual(old_cert,new_cert)
        self.assertEqual(old_events,new_events)
        self.assertEqual(seal['unrelated_topic_appended_records'],0)
        print('PASS: unchanged run reproduces original v1 certificate and event bodies')

    def test_unrelated_append_allowed_and_old_verifier_rejected(self):
        raw,marker,lo,hi,changes,markers=original()
        _,events0,cert0,_=validate_and_prepare_run_scoped(raw,lo,hi,markers,RUN,changes,CFG)
        extended,extended_hi=append_record(raw,hi)
        with self.assertRaisesRegex(ValueError,'SOURCE_OFFSET_MOVED_SINCE_RUN_SEAL'):
            verify_marker(marker,extended,lo,extended_hi)
        r,events,cert,seal=validate_and_prepare_run_scoped(
            extended,lo,extended_hi,markers,RUN,changes,CFG)
        self.assertTrue(r['pass'],r)
        self.assertEqual(events,events0)
        self.assertEqual(cert,cert0)
        self.assertEqual(seal['unrelated_topic_appended_records'],1)
        print('PASS: unrelated later run allowed, without changing certified identity')

    def test_multiple_unrelated_appends_on_different_partitions_allowed(self):
        raw,marker,lo,hi,changes,markers=original()
        for p in (0,2,0,1):
            # Each append must have an independent event ID; verifier ignores all
            # non-target-run events while preserving complete raw snapshot bounds.
            raw,hi=append_record(raw,hi,partition=p)
        seal=verify_run_scoped_marker(marker,raw,lo,hi)
        self.assertEqual(seal['unrelated_topic_appended_records'],4)
        r,events,cert,_=validate_and_prepare_run_scoped(raw,lo,hi,markers,RUN,changes,CFG)
        self.assertTrue(r['pass'])
        print('PASS: changes to all source partitions do not invalidate target-run seal')

    def test_same_run_append_rejected_even_with_more_topic_high(self):
        raw,marker,lo,hi,changes,markers=original()
        extended,high=append_record(raw,hi,same_run=True)
        with self.assertRaisesRegex(ValueError,'TARGET_RUN_APPENDED_AFTER_SEAL'):
            verify_run_scoped_marker(marker,extended,lo,high)
        print('PASS: unauthorized later target-run event fails closed')

    def test_bad_record_bytes_rejected(self):
        raw,marker,lo,hi,changes,markers=original()
        corrupt=list(raw)
        p,o,k,v=corrupt[0]
        row=json.loads(v); row['craving']=1
        corrupt[0]=(p,o,k,canonical(row))
        with self.assertRaisesRegex(ValueError,'TARGET_RUN_ACKED_BYTES_OR_OFFSETS_MISMATCH'):
            verify_run_scoped_marker(marker,corrupt,lo,hi)
        print('PASS: per-record source digest mismatch rejected')

    def test_source_retention_or_partition_movement_rejected(self):
        raw,marker,lo,hi,changes,markers=original()
        with self.assertRaisesRegex(ValueError,'SOURCE_ARCHIVE_TRUNCATED'):
            verify_run_scoped_marker(marker,raw,{0:1,1:0,2:0},hi)
        with self.assertRaisesRegex(ValueError,'SOURCE_HIGH_WATERMARK_REGRESSED'):
            verify_run_scoped_marker(marker,raw,lo,{**hi,1:hi[1]-1})
        print('PASS: missing source bytes or regressed partition watermark blocked')

    def test_edited_marker_and_duplicate_marker_rejected(self):
        raw,marker,lo,hi,changes,markers=original()
        forged=copy.deepcopy(marker)
        forged['expected_raw']=900
        with self.assertRaisesRegex(ValueError,'RUN_MARKER_CHECKSUM_MISMATCH'):
            verify_run_scoped_marker(forged,raw,lo,hi)
        with self.assertRaisesRegex(ValueError,'EXACTLY_ONE_RUN_COMPLETION_MARKER_REQUIRED'):
            validate_and_prepare_run_scoped(raw,lo,hi,markers+markers,RUN,changes,CFG)
        print('PASS: marker integrity and exactly-one-marker enforced')

    def test_wrong_aggregate_blocks_certification_with_unrelated_append(self):
        raw,marker,lo,hi,changes,markers=original()
        raw,hi=append_record(raw,hi)
        wrong=list(changes)
        p,o,k,v=wrong[0]; row=json.loads(v);row['event_count']=111
        wrong[0]=(p,o,k,canonical(row))
        report,events,cert,seal=validate_and_prepare_run_scoped(
            raw,lo,hi,markers,RUN,wrong,CFG)
        self.assertFalse(report['pass'])
        self.assertEqual(events,[])
        self.assertIsNone(cert)
        print('PASS: unchanged run seal cannot bypass aggregate mismatch')

    def test_cross_partition_target_user_still_rejected(self):
        run='p0_sealed_t12_split_test'
        raw,marker,lo,hi=fixture(run,[0,1,2,0,1,2])
        marker_rows=[(0,0,run.encode(),canonical(marker))]
        self.assertEqual(verify_run_scoped_marker(marker,raw,lo,hi)['verified_record_proofs'],6)
        with self.assertRaisesRegex(ValueError,'Same source run/user spans multiple partitions'):
            validate_and_prepare_run_scoped(raw,lo,hi,marker_rows,run,[],CFG)
        print('PASS: split-user unsafe partition ordering still rejected')


if __name__=='__main__':
    unittest.main(verbosity=2)
