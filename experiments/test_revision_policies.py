#!/usr/bin/env python3
"""Deterministic tests of real scheduler flush path and evaluation math, fake I/O."""
import argparse
import copy
import pathlib
import sys
import time
import unittest
from unittest.mock import patch

ROOT=pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT));sys.path.insert(0,str(ROOT/'experiments'))
from test_revision_runtime import load_service, event
from test_revision_upstream import Fixture, raw, BASE
from simulator.revision_source import schedule, coverage_state
from llm_reasoner.scheduler_policy import Policy, TokenBucket
from revision_eval_metrics import signatures, metrics, distribution
from revision_evaluation_matrix import profiles, plan


class FakeProducer:
    def __init__(self):self.records=[]
    def send(self,topic,key,value):
        self.records.append((topic,copy.deepcopy(value)));return self
    def get(self,timeout):return None


class FakeTracker:
    def __init__(self):self.done=[]
    def mark_done(self,*args):self.done.append(args)
    def commit_contiguous(self):pass


def pending_entry(eid,severity='HIGH',offset=0,age=.2,semantic_type='ELEVATED_STRESS'):
    e=event(eid);e.update(severity=severity,semantic_type=semantic_type,user_id='u'+str(offset))
    return dict(topic='t',partition=0,offset=offset,key=e['user_id'],semantic_event=e,
                arrived_at=100+offset,arrival_epoch_ms=100000+offset,arrived_mono=time.monotonic()-age,
                flush_at=time.time()-max(0,age-.1),initial_route='llm' if semantic_type=='COMBINED_RELAPSE_RISK' else 'fast_llm')


class Tests(unittest.TestCase):
    def service(self,policy):
        m,_=load_service('llm_reasoner/reasoning_scheduler.py');m.POLICY=policy
        m.AUDIT_TOPIC='audit';m.MAX_LLM_REQUESTS_PER_SEC=m.MAX_FAST_LLM_REQUESTS_PER_SEC=1
        m.COALESCE_SEC=.1
        return m
    def flush(self,m,entries,full=None,fast=None):
        p=FakeProducer();t=FakeTracker();pending={str(i):e for i,e in enumerate(entries)}
        full=full if full is not None else TokenBucket(1,lambda:0)
        fast=fast if fast is not None else TokenBucket(1,lambda:0)
        m.flush_ready_coalesced(pending,p,t,{},full,fast)
        return pending,[v for topic,v in p.records if topic=='audit'],p,t
    def test_fifo_and_severity_actual_dispatch_order(self):
        for name,expected in [('fifo','medium'),('severity_priority','high'),('priority_coalesce','high'),('hybrid','high')]:
            m=self.service(Policy(name,'fixed','token_bucket'))
            pending,a,p,t=self.flush(m,[pending_entry('medium','MEDIUM',0),pending_entry('high','HIGH',1)])
            self.assertFalse(pending);self.assertEqual(len(t.done),2)
            self.assertEqual(a[0]['semantic_event_id'],expected);self.assertEqual(a[0]['outcome'],'DISPATCHED')
            self.assertEqual(a[1]['outcome'],'DROPPED');self.assertEqual(a[1]['reason'],'fast_global_rate_limit')
            self.assertEqual(a[0]['scheduler_policy'],name)
            self.assertGreaterEqual(a[0]['scheduler_queue_wait_ms'],0)
    def test_budget_refill(self):
        now=[0.];b=TokenBucket(2,lambda:now[0])
        self.assertTrue(b.available());b.append(0);b.append(0);self.assertFalse(b.available())
        now[0]=.49;self.assertFalse(b.available());now[0]=.5;self.assertTrue(b.available());b.append(0)
        now[0]=20;self.assertTrue(b.available());self.assertEqual(b.tokens,2)
    def test_coalesce_keys_and_ablations(self):
        k=('r','u','s','HIGH')
        for name in ('fifo','severity_priority','priority_coalesce','hybrid'):
            p=Policy(name);a=p.key(k,event('1'));b=p.key(k,event('2'))
            self.assertEqual(a==b,name in ('priority_coalesce','hybrid'))
            self.assertEqual(p.priority_filter,name=='hybrid');self.assertEqual(p.cooldown,name=='hybrid')
    def test_full_rate_fallback_actual_route(self):
        m=self.service(Policy('hybrid','fixed','token_bucket','fallback'));full=TokenBucket(1,lambda:0);full.append(0)
        pending,a,p,t=self.flush(m,[pending_entry('r1',semantic_type='COMBINED_RELAPSE_RISK')],full=full)
        self.assertFalse(pending);self.assertEqual(a[0]['outcome'],'DISPATCHED');self.assertEqual(a[0]['selected_route'],'fast_llm')
        self.assertEqual(a[0]['preferred_route'],'llm');self.assertEqual(a[0]['admission_reason'],'full_rate_limit_fallback')
        self.assertEqual(next(v for topic,v in p.records if topic==m.OUT_FAST_REQUEST_TOPIC)['preferred_route'],'llm')
    def test_wait_and_deadline(self):
        m=self.service(Policy('hybrid','fixed','token_bucket','wait',3));fast=TokenBucket(1,lambda:0);fast.append(0)
        pending,a,p,t=self.flush(m,[pending_entry('waiting')],fast=fast)
        self.assertEqual(len(pending),1);self.assertFalse(a);self.assertFalse(t.done)
        e=next(iter(pending.values()));self.assertEqual(e['deferred_checks'],1)
        e['arrived_mono']=time.monotonic()-4
        pending,a,p,t=self.flush(m,[e],fast=fast)
        self.assertFalse(pending);self.assertEqual(a[0]['reason'],'scheduler_wait_deadline');self.assertEqual(a[0]['outcome'],'DROPPED')
    def test_wait_releases_when_tokens_refill(self):
        m=self.service(Policy('fifo','fixed','token_bucket','wait',3));now=[0.];fast=TokenBucket(1,lambda:now[0]);fast.append(0)
        pending,a,p,t=self.flush(m,[pending_entry('waiting')],fast=fast);self.assertFalse(a)
        now[0]=1.;pending,a,p,t=self.flush(m,list(pending.values()),fast=fast)
        self.assertFalse(pending);self.assertEqual(a[0]['outcome'],'DISPATCHED');self.assertEqual(a[0]['deferred_checks'],1)
    def test_fixed_dynamic_threshold_and_weight(self):
        for mode,expected in [('fixed','fast_llm'),('dynamic','llm')]:
            m=self.service(Policy('hybrid',mode,'token_bucket'))
            pending,a,p,t=self.flush(m,[pending_entry('aged',age=3.2)])
            self.assertEqual(a[0]['selected_route'],expected);self.assertEqual(a[0]['initial_route'],'fast_llm')
        m=self.service(Policy('hybrid','fixed','token_bucket',evidence_weight=2))
        e=event();self.assertEqual(m.choose_route_with_score(e,m.compute_priority_score(e,evidence_weight=2)),'llm')
        self.assertEqual(m.compute_priority_score(e),m.compute_priority_score(e,evidence_weight=.2))
    def test_matrix_has_common_conditions(self):
        a=argparse.Namespace(suite='core',seeds=[42,43],bootstrap='localhost:9092',ksql_url='http://localhost:8088',mode='coverage',users=18,steps=12,interval=5,jitter=.1,synchronized=False,warmup=1,timeout=120)
        p=plan(a);self.assertEqual(len(p),10);self.assertEqual(p,plan(a));self.assertEqual(set(x['profile'] for x in p),set(profiles('core')))
        for row in p:
            args=row['command'];self.assertIn('--evaluation',args);self.assertEqual(args[args.index('--rate-mode')+1],'token_bucket')
            self.assertEqual(args[args.index('--source-clock')+1],'planned');self.assertEqual(args[args.index('--publication-policy')+1],'all_matched_windows')
    def test_18_user_planned_coverage(self):
        for seed in (42,43,44):
            for offsets in (True,False):
                users=tuple('user_'+str(i+1) for i in range(18));f=Fixture(users)
                for t,i,step in schedule(18,12,5,.1,seed,offsets):
                    scenario,s=coverage_state(i%9,step);f.add(raw(users[i],step,BASE+round(t*1000),scenario=scenario,**s))
                for u in users:f.marker(u,True);f.fold(u)
                f.release();d=f.engine.report()
                self.assertEqual(set(d['dominant_counts']),{'R'+str(i) for i in range(9)},(seed,offsets))
    def test_signature_relative_times_and_missing_outcomes(self):
        def fixture(epoch):
            source={'source_clock':'planned','event_time_epoch_ms':epoch,'raw':[{'value':{'user_id':'u','run_id':str(epoch),'event_id':str(epoch),'timestamp':epoch+5000,'scenario_onset_ms':epoch+5000,'sent_at_ms':epoch+5002,'planned_emit_ms':epoch+5000,'scenario':'stress_rising','stress':8}}]}
            up={'window_ledger':[{'user_id':'u','window_start_ms':epoch,'window_end_ms':epoch+25000,'outcome':'NO_MATCH','dominant_rule':None,'all_rules':[],'aggregate':{'event_count':1,'last_event_ts_ms':epoch+5000,'stress_avg':8,'last_sent_at_ms':epoch+5002}}]}
            return source,up
        a,b=fixture(100000);c,d=fixture(200000)
        self.assertEqual(signatures(a,b,[]),signatures(c,d,[]));c['raw'][0]['value']['stress']=9
        self.assertNotEqual(signatures(a,b,[])['raw'],signatures(c,d,[])['raw'])
        report={'input':[],'records':{k:[] for k in ('intervention','reasoning','audit')},'final_by_id':{}}
        m=metrics(report,a,b);self.assertEqual(m['risk_episodes']['episodes'],1);self.assertEqual(m['risk_episodes']['no_coping_by_end'],1)
        self.assertEqual(m['risk_episodes']['coping_by_deadline']['30000'],0);self.assertIsNone(distribution([])['p95'])
    def test_invalid_configs(self):
        for args in [{'name':'wrong'},{'max_wait_sec':0},{'evidence_weight':2.1},{'rate_mode':'wrong'}]:
            with self.assertRaises(ValueError):Policy(**args)

    def test_reservation_floor_refill_and_zero_equivalence(self):
        now=[0.0]
        for rate in (3,4):
            legacy=TokenBucket(rate,lambda:now[0])
            zero=TokenBucket(rate,lambda:now[0],reservation_ratio=0)
            for i in range(100):
                now[0]+=(i%7)*.037
                severity=('HIGH','VERY_HIGH','MEDIUM')[i%3]
                self.assertEqual(legacy.available(),zero.available(severity))
                if legacy.available():
                    legacy.append(0);zero.append(0,severity)
                self.assertEqual(legacy.tokens,zero.tokens)
            for ratio in (.25,.5):
                now[0]=0.;b=TokenBucket(rate,lambda:now[0],reservation_ratio=ratio)
                floor=rate*ratio; ordinary=0
                while b.available('HIGH'):
                    b.append(0,'HIGH');ordinary+=1
                self.assertGreaterEqual(b.tokens,floor)
                self.assertEqual(ordinary,int(rate-floor))
                self.assertEqual(b.available('MEDIUM'),False)
                if b.tokens>=1:
                    self.assertTrue(b.available('VERY_HIGH'));before=b.tokens
                    with self.assertRaises(RuntimeError):b.append(0,'HIGH')
                    b.append(0,'VERY_HIGH');self.assertEqual(b.tokens,before-1)
                now[0]=100.;self.assertTrue(b.available('HIGH'));self.assertEqual(b.tokens,rate)
                used=0
                while b.available('VERY_HIGH'):b.append(0,'VERY_HIGH');used+=1
                self.assertEqual(used,rate);self.assertEqual(b.tokens,0.)
        for ratio in (-.1,1.,float('nan'),float('inf')):
            with self.assertRaises(ValueError):Policy(rate_mode='token_bucket',reservation_ratio=ratio)
        with self.assertRaises(ValueError):Policy(rate_mode='rolling',reservation_ratio=.25)
        with self.assertRaises(ValueError):TokenBucket(1,reservation_ratio=.25)
        self.assertEqual(Policy.from_env({'REVISION_RATE_MODE':'token_bucket','REVISION_RESERVATION_RATIO':'.5'}).reservation_ratio,.5)

    def test_reservation_real_dispatch_fallback_and_audit(self):
        m=self.service(Policy('hybrid','fixed','token_bucket','fallback',reservation_ratio=.25))
        full=TokenBucket(3,lambda:0,reservation_ratio=.25)
        fast=TokenBucket(4,lambda:0,reservation_ratio=.25)
        full.append(0,'VERY_HIGH');full.append(0,'VERY_HIGH')
        p,a,_,_=self.flush(m,[pending_entry('high','HIGH',0,semantic_type='COMBINED_RELAPSE_RISK')],full=full,fast=fast)
        self.assertFalse(p);self.assertEqual(a[0]['outcome'],'DISPATCHED')
        self.assertEqual(a[0]['selected_route'],'fast_llm')
        self.assertTrue(a[0]['reservation_admission']['llm']['blocked_by_reservation'])
        self.assertTrue(a[0]['reservation_dispatch']['eligible'])
        self.assertEqual(full.tokens,1);self.assertEqual(fast.tokens,3)
        p,a,_,_=self.flush(m,[pending_entry('vh','VERY_HIGH',1,semantic_type='COMBINED_RELAPSE_RISK')],full=full,fast=fast)
        self.assertFalse(p);self.assertEqual(a[0]['selected_route'],'llm')
        self.assertEqual(full.tokens,0);self.assertEqual(fast.tokens,3)
        fast.append(0,'VERY_HIGH');fast.append(0,'VERY_HIGH')
        p,a,_,_=self.flush(m,[pending_entry('vh-fallback','VERY_HIGH',2,semantic_type='COMBINED_RELAPSE_RISK')],full=full,fast=fast)
        self.assertFalse(p);self.assertEqual(a[0]['selected_route'],'fast_llm')
        self.assertTrue(a[0]['reservation_dispatch']['eligible']);self.assertEqual(fast.tokens,0)

if __name__=='__main__':unittest.main(verbosity=2)
