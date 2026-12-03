#!/usr/bin/env python3
"""Pure contract tests, no Kafka or Ollama access. Synthetic CEP fixtures use
independent fold helper; actual broker verification is revision_integrated_run.
"""
import json
import copy
import pathlib
import sys
import types
import unittest
from unittest.mock import patch
from collections import defaultdict
ROOT=pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from revision_runtime import canonical, source_prefix_next, progress_marker
from rule_engine.confirmed_pipeline import ConfirmedPipeline
from rule_engine.window_contract import expected_windows
from rule_engine.state_store import ConfirmedStateStore
from simulator.revision_source import schedule, coverage_state
from ksqldb.deploy_ksql import build_revision_sql
# Load actual semantic output constructor without Kafka installed locally.
kafka=types.ModuleType('kafka');kafka.KafkaConsumer=kafka.KafkaProducer=object
errors=types.ModuleType('kafka.errors');errors.NoBrokersAvailable=errors.KafkaError=RuntimeError
with patch.dict(sys.modules,{'kafka':kafka,'kafka.errors':errors}):
    from rule_engine.rule_engine import build_semantic_event
TAG='rev_0123456789ab'; BASE=1700000000000
CONFIG=json.loads((ROOT/'rule_engine/config.json').read_text())

def raw(user,step,ts,**extra):
    e=dict(event_id=f'{user}:{step}',run_id=TAG,user_id=user,source_seq=step,timestamp=ts,sent_at_ms=ts,
           scenario_onset_ms=min(BASE,ts),craving=2,stress=2,motivation=8,self_efficacy=8,strategy_use=3,
           receptivity=1,is_moving=0,in_meeting=0,location_type='home',scenario='baseline')
    e.update(extra);return e

class Fixture:
    def __init__(self,users=('user_1',),config=CONFIG):
        self.engine=ConfirmedPipeline(TAG,users,config,build_semantic_event);self.prev={};self.events=[]
    def add(self,e):
        x=self.engine;u=e['user_id'];x.on_raw(0,len(x.raw_records),u.encode(),canonical(e))
    def marker(self,u,terminal=False,count=None,safe=None):
        x=self.engine; rows=x.raw[u]; count=len(rows) if count is None else count
        safe=(max(r[2]['timestamp'] for r in rows[:count])+(30001 if terminal else 0)) if safe is None else safe
        m=progress_marker(TAG,u,count,x.hashes[u][count-1],self.prev.get(u),safe,terminal,BASE)
        x.on_marker(0,len(x.markers),u.encode(),canonical(m));self.prev[u]=m['marker_id'];return m
    def change(self,row):
        x=self.engine; row={**row,'ksql_emit_ts_ms':BASE+1,'ksql_latency_ms':1}
        x.on_change(0,len(x.changes),None,canonical(row))
    def fold(self,u):
        for row in expected_windows(self.engine.raw[u]).values():self.change(row)
    def publish(self,e):
        self.events.append(e);return {'offset':len(self.events)-1,'partition':0}
    def release(self):return self.engine.advance_ready(self.publish,lambda:BASE+50000)

class Tests(unittest.TestCase):
    def test_schedule(self):
        a=schedule(9,12,5,.1,42,True);b=schedule(9,12,5,.1,43,True)
        self.assertEqual(len(a),108);self.assertEqual(a,schedule(9,12,5,.1,42,True));self.assertNotEqual(a,b)
        self.assertEqual(len({t for t,u,s in a if s==0}),9)
        for u in range(9):self.assertEqual([s for t,i,s in a if i==u],list(range(12)))
    def test_ddl_scope(self):
        cfg=json.loads((ROOT/'ksqldb/ksql_config.json').read_text());sql,stream,table=build_revision_sql(cfg,TAG)
        self.assertIn('GRACE PERIOD 5 SECONDS',sql);self.assertIn('PARTITIONS=1',sql);self.assertIn('EMIT CHANGES',sql)
        self.assertIn('HAVING COUNT(*) >= 1',sql);self.assertNotIn('DROP TABLE',sql);self.assertNotIn('raw_state_events',sql)
        self.assertRaises(ValueError,build_revision_sql,cfg,'raw_state_events')
    def test_missing_and_wrong_aggregate_wait_then_release(self):
        f=Fixture();f.add(raw('user_1',0,BASE,stress=8));f.add(raw('user_1',1,BASE+5000,stress=10))
        f.marker('user_1',True);self.assertEqual(f.release(),0);self.assertEqual(len(f.events),0)
        actual=expected_windows(f.engine.raw['user_1']);key=(TAG,'user_1',BASE,BASE+25000)
        self.assertEqual(actual[key]['stress_avg'],9);self.assertEqual(actual[key]['event_count'],2)
        for k,r in actual.items():f.change({**r,'stress_avg':1} if k==key else r)
        self.assertEqual(f.release(),0);f.change(actual[key]);self.assertEqual(f.release(),1)
        self.assertTrue(f.engine.complete());self.assertEqual(len(f.engine.ledger),6)
        self.assertEqual(f.engine.report()['window_outcomes'],{'LOW_COUNT_FILTERED':2,'MATCH':4})
        self.assertEqual(len(f.events),4);self.assertTrue(all(e['rule_id']=='R6' for e in f.events));self.assertEqual(f.release(),0)
    def test_context_out_of_order(self):
        f=Fixture();f.add(raw('user_1',0,BASE+5000,receptivity=0));f.add(raw('user_1',1,BASE,receptivity=1))
        f.marker('user_1',True);f.fold('user_1');f.release()
        rows=[r for r in f.engine.ledger if r['event_count']==2];self.assertEqual(len(rows),4)
        self.assertTrue(all(r['dominant_rule']=='R0' and r['context_source_offset']==0 for r in rows))
        self.assertTrue(all(r['context_differences']['receptivity']=={'offset_order':1,'event_time':0} for r in rows))
    def test_independent_user_progress(self):
        f=Fixture(('user_1','user_2'))
        for u in ('user_1','user_2'):
            f.add(raw(u,0,BASE,stress=8));f.add(raw(u,1,BASE+5000,stress=8));f.marker(u,True)
        f.fold('user_2');self.assertEqual(f.release(),1)
        self.assertEqual({e['user_id'] for e in f.events},{'user_2'});self.assertFalse(f.engine.complete())
        f.fold('user_1');self.assertEqual(f.release(),1);self.assertTrue(f.engine.complete())
    def test_late_after_progress_rejected(self):
        f=Fixture();f.add(raw('user_1',0,BASE));f.marker('user_1');f.release()
        with self.assertRaisesRegex(ValueError,'violates'):f.add(raw('user_1',1,BASE-1))
    def test_late_already_consumed_before_marker_rejected(self):
        f=Fixture();f.add(raw('user_1',0,BASE));f.add(raw('user_1',1,BASE-1));f.marker('user_1',count=1)
        with self.assertRaisesRegex(ValueError,'promise violated'):f.release()
    def test_post_seal_and_conflicting_updates_rejected(self):
        f=Fixture();f.add(raw('user_1',0,BASE));f.add(raw('user_1',1,BASE+5000));f.marker('user_1',True);f.fold('user_1');f.release()
        row=next(iter(expected_windows(f.engine.raw['user_1']).values()));f.change(row)
        self.assertEqual(f.engine.closed_identical_updates,1)
        with self.assertRaisesRegex(ValueError,'Conflicting'):f.change({**row,'stress_avg':9})
        with self.assertRaisesRegex(ValueError,'violates'):f.add(raw('user_1',2,BASE+100000))
    def test_marker_hash_and_sequence(self):
        f=Fixture();f.add(raw('user_1',0,BASE));m=progress_marker(TAG,'user_1',1,'bad',None,BASE,False,BASE)
        f.engine.on_marker(0,0,b'user_1',canonical(m))
        with self.assertRaisesRegex(ValueError,'checksum'):f.release()
        g=Fixture();g.add(raw('user_1',0,BASE))
        with self.assertRaisesRegex(ValueError,'sequence'):g.add(raw('user_1',3,BASE+5000))
    def test_history_gap(self):
        state=ConfirmedStateStore(CONFIG,TAG,'user_1',5000)
        for s,v in ((0,2),(5000,4),(15000,7)):
            state.add_history('user_1',dict(run_id=TAG,user_id='user_1',window_start_ms=BASE+s,stress_avg=v))
        self.assertFalse(state.is_rising('user_1','stress_avg'));self.assertEqual(state.get_recent_values('user_1','stress_avg'),[7.])
        with self.assertRaisesRegex(ValueError,'ordering'):state.add_history('user_1',dict(run_id=TAG,user_id='user_1',window_start_ms=BASE+10000))
    def test_state_change_policy(self):
        c=copy.deepcopy(CONFIG);c['confirmed_pipeline']['publication_policy']='state_change_ttl'
        f=Fixture(config=c);f.add(raw('user_1',0,BASE,stress=8));f.add(raw('user_1',1,BASE+5000,stress=8))
        f.marker('user_1',True);f.fold('user_1');f.release()
        self.assertEqual(len(f.events),1)
        self.assertEqual(f.engine.report()['window_outcomes'],{'LOW_COUNT_FILTERED':2,'MATCH':1,'MATCH_SUPPRESSED_STATE':3})
        self.assertEqual(f.engine.report()['dominant_counts'],{'R6':4})
    def test_coverage_fixture(self):
        users=tuple('user_'+str(i+1) for i in range(9));f=Fixture(users)
        for t,i,step in schedule(9,12,5,.1,42,True):
            scenario,s=coverage_state(i,step);f.add(raw(users[i],step,BASE+round(t*1000),scenario=scenario,**s))
        for u in users:f.marker(u,True);f.fold(u)
        f.release();d=f.engine.report();self.assertTrue(d['complete']);self.assertEqual(set(d['dominant_counts']),{'R'+str(i) for i in range(9)})
        self.assertEqual(len(d['window_ledger']),sum(d['window_outcomes'].values()))
        self.assertEqual(len(f.events),d['window_outcomes']['MATCH']);self.assertEqual(len({e['semantic_event_id'] for e in f.events}),len(f.events))

if __name__=='__main__':unittest.main(verbosity=2)
