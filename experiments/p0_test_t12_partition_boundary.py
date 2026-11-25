#!/usr/bin/env python3
"""Offline T12-A boundary tests using existing audited pipeline (no Kafka writes)."""
from __future__ import annotations
import json
from pathlib import Path
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'experiments'))
sys.path.insert(0,str(ROOT/'rule_engine'))
from p0_run_completion_protocol import record_proof,build_marker,canonical,verify_marker
from p0_certify_sealed_run import validate_and_prepare
from p0_closed_run_audit import expected_windows

CFG=json.loads((ROOT/'rule_engine'/'config.json').read_text())
BASE=1795600000000//5000*5000


def fixture(run,partitions):
    user='p0_sealed_user_'+run.replace('p0_sealed_','')
    raw=[];proofs=[];ids=[]
    for i,p in enumerate(partitions):
        event={'run_id':run,'user_id':user,'event_id':f'{run}_{i}',
             'timestamp':BASE+i*5000,'sent_at_ms':BASE+i*5000,
             'craving':[5,8,9,8][i%4], 'stress':[5,8,9,8][i%4],
             'motivation':[5,3,2,2][i%4], 'self_efficacy':[5,3,2,2][i%4],
             'strategy_use':3,'receptivity':1,'is_moving':0,'in_meeting':0,
             'location_type':'unit','scenario':'t12'}
        key=user.encode();val=canonical(event)
        # Offsets per-partition are independent, not globally sequential.
        off=sum(1 for r in raw if r[0]==p)
        raw.append((p,off,key,val));proofs.append(record_proof(p,off,key,val))
        ids.append(event['event_id'])
    high={0:0,1:0,2:0}
    for p,off,_,_ in raw:
        high[p]=max(high[p],off+1)
    low={0:0,1:0,2:0}
    marker=build_marker(run,user,proofs,ids,high,low,'offline-t12')
    return sorted(raw,key=lambda r:(r[0],r[1])),marker,low,high


class Tests(unittest.TestCase):
    def test_same_run_user_forced_multi_partition_is_rejected(self):
        run='p0_sealed_t12_split_unit'
        raw,marker,lo,hi=fixture(run,[0,1,2,0])
        self.assertEqual(verify_marker(marker,raw,lo,hi)['verified_record_proofs'],4)
        marker_row=[(0,0,run.encode(),canonical(marker))]
        with self.assertRaisesRegex(ValueError,'Same source run/user spans multiple partitions'):
            validate_and_prepare(raw,lo,hi,marker_row,run,[],CFG)
        print('PASS split-user multi-partition rejected after valid producer proof')

    def test_single_partition_one_run_certifies(self):
        run='p0_sealed_t12_single_unit'
        raw,marker,lo,hi=fixture(run,[1,1,1,1])
        source=[(p,o,json.loads(v)) for p,o,k,v in raw]
        windows=expected_windows(source)
        changes=[]
        for offset,(key,row) in enumerate(sorted(windows.items())):
            k=canonical({'RUN_ID':key[0],'USER_ID':key[1],
                         'WINDOW_START_MS':key[2],'WINDOW_END_MS':key[3]})
            changes.append((1,offset,k,canonical(row)))
        report,events,cert,seal=validate_and_prepare(raw,lo,hi,
            [(0,0,run.encode(),canonical(marker))],run,changes,CFG)
        self.assertTrue(report['pass'],report)
        self.assertEqual(seal['verified_record_proofs'],4)
        self.assertTrue(cert)
        print('PASS independent source partition-1 run certified')

    def test_partition_offsets_not_global_offsets(self):
        raw,marker,lo,hi=fixture('p0_sealed_t12_offsets_unit',[0,1,2,0])
        self.assertEqual(hi,{0:2,1:1,2:1})
        self.assertEqual([(p,o) for p,o,_,_ in raw],[(0,0),(0,1),(1,0),(2,0)])
        self.assertEqual(verify_marker(marker,raw,lo,hi)['verified_record_proofs'],4)
        print('PASS proof validates independent partition offsets')


if __name__=='__main__':
    unittest.main(verbosity=2)
