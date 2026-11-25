#!/usr/bin/env python3
"""P0 durable state smoke checks, no Kafka broker needed."""
import json
import os
import sys
import tempfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'rule_engine'))
from p0_runtime_rule_engine import Pipeline
from p0_durable_state import pack, unpack, CheckpointDB

cfg=json.loads((ROOT/'rule_engine'/'config.json').read_text())

def row(run, user, start, count, ts, craving=7.0, stress=7.0, motivation=3.0, efficacy=3.0):
    return dict(run_id=run,user_id=user,window_start_ms=start,window_end_ms=start+25000,
                event_count=count,last_event_ts_ms=ts,craving_avg=craving,stress_avg=stress,
                motivation_avg=motivation,self_efficacy_avg=efficacy,latest_receptivity=1)

ident={'input':'risk_windows_p0_changes_min1','output':'semantic_events_p0_durable_v3','run_prefix':'p0_live_'}
orig=Pipeline(cfg,grace_ms=5000,holdback_ms=1000,min_events=2)
orig.on_change(row('p0_live_restart','u1',0,1,0),1000)
orig.on_change(row('p0_live_restart','u1',0,2,10000),1100)
orig.on_change(row('p0_live_restart','u1',0,3,20000,7.67,7.67,3,3),1200)
orig.on_change(row('p0_live_restart','u1',50000,1,50000),1300)
# Release first window; should produce one R1 after it is finalized.
out1=orig.release(3000)
assert len(out1)==1 and out1[0]['rule_id']=='R1',out1
orig.on_change(row('p0_live_restart','u1',100000,1,100000),3200)
with tempfile.TemporaryDirectory() as temp:
    store=CheckpointDB(os.path.join(temp,'checkpoint.sqlite'))
    store.save(pack(orig,{'0':8,'1':12,'2':17},ident))
    stored=store.read()
    store.close()
    recovered=Pipeline(cfg,grace_ms=5000,holdback_ms=1000,min_events=2)
    offsets=unpack(stored,recovered)
    assert offsets=={'0':8,'1':12,'2':17}
    assert recovered.finalizer.remaining()==orig.finalizer.remaining()
    assert recovered.last_start==orig.last_start
    assert recovered.emitted_ids==orig.emitted_ids
    assert recovered.finalizer.watermarks==orig.finalizer.watermarks
    assert recovered.states.keys()==orig.states.keys()
    assert len(recovered.states[('p0_live_restart','u1')].history['u1'])==1
    assert recovered.release(3500)==[]
    recovered.on_change(row('p0_live_restart','u1',0,3,20000),3600)
    assert recovered.finalizer.stats['updates_after_finalization']==1
    print('PASS restore finalized IDs, histories, offsets and pending windows')

# Crash after output ACK but before checkpoint => deterministic IDs on replay.
again=Pipeline(cfg,grace_ms=5000,holdback_ms=1000,min_events=2)
for r,t in [(row('p0_live_restart','u1',0,1,0),1000),
            (row('p0_live_restart','u1',0,2,10000),1100),
            (row('p0_live_restart','u1',0,3,20000,7.67,7.67,3,3),1200),
            (row('p0_live_restart','u1',50000,1,50000),1300)]:
    again.on_change(r,t)
out2=again.release(3000)
assert [x['semantic_event_id'] for x in out1]==[x['semantic_event_id'] for x in out2]
print('PASS replay ID stability (at-least-once; downstream dedup still required)')

# Same user identifier in different run must not use previous trajectory history.
multi=Pipeline(cfg,holdback_ms=0)
multi.on_change(row('p0_live_run1','u1',0,2,20000),1000)
multi.on_change(row('p0_live_run2','u1',0,2,20000),1000)
multi.on_change(row('p0_live_run1','u1',50000,1,50000),1001)
out=multi.release(1002)
assert len(out)==1 and out[0]['run_id']=='p0_live_run1'
print('PASS run/user isolation')
print('ALL 3 P0 DURABLE STATE TESTS PASSED')
