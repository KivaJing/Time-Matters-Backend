#!/usr/bin/env python3
"""Pure Python tests against original rules.py; no Kafka access."""
import json
import sys
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'rule_engine'))
from p0_runtime_rule_engine import Pipeline,semantic_id,parse_change


def window(start, count, value, run='p0_live_test',user='u', ts=0):
    return {
        'run_id':run, 'user_id':user,
        'window_start_ms':start,'window_end_ms':start+25000,
        'event_count':count,'last_event_ts_ms':ts,
        'craving_avg':value,'stress_avg':value,
        'motivation_avg':3.0 if value>=7 else 8.0,
        'self_efficacy_avg':3.0 if value>=7 else 8.0,
        'craving_max':round(value),'stress_max':round(value),
        'latest_receptivity':1,
    }


def main():
    config=json.loads((ROOT/'rule_engine'/'config.json').read_text(encoding='utf-8'))
    p=Pipeline(config,holdback_ms=1000)
    p.on_change(window(0,1,5,ts=0),0)
    p.on_change(window(0,2,7,ts=10000),1)
    p.on_change(window(0,3,23/3,ts=20000),2)
    assert p.release(3000)==[], 'should wait for watermark'
    p.on_change(window(45000,1,2,ts=50000),3)
    out=p.release(2000)
    assert len(out)==1,out
    assert out[0]['rule_id']=='R1',out
    assert out[0]['evidence']['event_count']==3,out
    assert out[0]['source_window_id']=='p0_live_test:u:0:25000',out
    assert out[0]['semantic_event_id']==semantic_id({'run_id':'p0_live_test','user_id':'u',
        'window_start_ms':0,'window_end_ms':25000},{'rule_id':'R1'})
    assert p.release(3000)==[]
    assert p.finalizer.stats['finalized']==1
    assert p.metrics['rule_R1']==1
    print('PASS: updated aggregate -> one R1 semantic with stable ID and lineage')
    q=Pipeline(config,holdback_ms=0)
    q.on_change(window(0,2,7,run='other_run',ts=20000),0)
    assert q.finalizer.remaining()==0
    print('PASS: only p0_live_ test data admitted')
    try:
        parse_change(None,json.dumps({'run_id':'p0_live_test'}).encode())
    except ValueError:
        print('PASS: invalid CHANGES row detected')
    else:
        raise AssertionError('bad row not rejected')
    print('ALL P0 RUNTIME PILOT UNIT TESTS PASSED')

if __name__=='__main__':
    main()
