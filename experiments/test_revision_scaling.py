"""Local-only regression tests for Revision 04. No live Kafka/Ollama needed."""
import argparse
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from test_revision_upstream import Fixture, raw, CONFIG, BASE, TAG, canonical, expected_windows
from rule_engine.window_contract import compare_windows, aggregate_members, membership_keys
from revision_runtime import DeltaJournal, verify_delta_journal, RegistryLookup, read_registry, register_events, admission_error, fingerprint, LINEAGE
from revision_resources import bytes_value, parse_docker_stats, gpu_rows, summarize, SERVICES
from revision_evaluation_matrix import plan
from simulator.revision_source import schedule, coverage_state


class ScalingTests(unittest.TestCase):
    def test_sqlite_registry_incremental(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/'allow.sqlite3';register_events(path,[]);lookup=RegistryLookup(path)
            e={k:k for k in LINEAGE};e.update(semantic_status='CONFIRMED',scheduler_eligible=True)
            self.assertEqual(admission_error(e,lookup,set()),'UNAUTHORIZED_FINGERPRINT')
            register_events(path,[e]);self.assertIsNone(admission_error(e,lookup,set()))
            self.assertEqual(read_registry(path),{e['semantic_event_id']:fingerprint(e)})
            self.assertEqual(admission_error(e,lookup,{e['semantic_event_id']}),'DUPLICATE_SEMANTIC_ID')
            altered={**e,'severity':'HIGH'}
            self.assertEqual(admission_error(altered,lookup,set()),'UNAUTHORIZED_FINGERPRINT')
            e2={**e,'semantic_event_id':'other'}
            with self.assertRaises(ValueError):register_events(path,[e2,altered])
            self.assertIsNone(lookup.get('other'));self.assertEqual(len(read_registry(path)),1)
            register_events(path,[e2]);self.assertEqual(len(read_registry(path)),2)

    def test_journal_delta_and_reconciliation(self):
        with tempfile.TemporaryDirectory() as d:
            j=DeltaJournal(d,'test',2);s={'raw':[],'changes':[]};j.checkpoint(s,{},force=True)
            s['raw'].append({'x':1});j.checkpoint(s,{},force=True)
            s['changes'].append({'y':2});s['raw'].append({'x':3});j.checkpoint(s,{},force=True)
            j.checkpoint(s,{},force=True)
            self.assertEqual(len(j.path.read_text().splitlines()),3)
            self.assertEqual(verify_delta_journal(j.path,s),{'raw':2,'changes':1})
            with self.assertRaises(ValueError):verify_delta_journal(j.path,{'raw':[{'x':2},{'x':3}],'changes':s['changes']})
            with self.assertRaises(ValueError):j.checkpoint({'raw':[],'changes':[]},{},force=True)

    def test_window_membership_reference(self):
        rows=[];groups={}
        for i,t in enumerate((BASE,BASE+10000,BASE+5000,BASE+22000)):
            e=raw('user_1',i,t,stress=i+3,receptivity=i%2)
            row=(0,i,e);rows.append(row)
            for k in membership_keys(e,25000,5000):groups.setdefault(k,[]).append(row)
        self.assertEqual({k:aggregate_members(k,v) for k,v in groups.items()},expected_windows(rows))

    def test_incremental_online_progress(self):
        f=Fixture();folded={}
        for i in range(60):
            f.add(raw('user_1',i,BASE+i*10000,stress=8 if i>5 else 2))
            f.marker('user_1')
            for k,v in expected_windows(f.engine.raw['user_1']).items():
                if folded.get(k)!=v:f.change(v);folded[k]=v
            self.assertEqual(f.release(),1)
            self.assertLessEqual(len(f.engine.members['user_1']),8)
        f.marker('user_1',True);self.assertEqual(f.release(),1)
        self.assertTrue(f.engine.complete());self.assertEqual(f.engine.aggregate_folds,len(f.engine.ledger))
        self.assertEqual(f.engine.confirmed_memberships,60*5)
        self.assertEqual(f.engine.members['user_1'],{})
        self.assertEqual(f.engine.latest['user_1'],{})
        self.assertFalse(compare_windows(expected_windows(f.engine.raw['user_1']),f.engine.closed['user_1']))

    def test_200_user_60_step_terminal_snapshot(self):
        # Synthetic independent CEP fixture, NOT a runtime scalability result.
        users=tuple('user_'+str(i+1) for i in range(200));f=Fixture(users)
        for t,i,step in schedule(200,60,10,.5,42,True):
            scenario,s=coverage_state(i%9,step);f.add(raw(users[i],step,BASE+round(t*1000),scenario=scenario,**s))
        for u in users:f.marker(u,True);f.fold(u)
        self.assertEqual(f.release(),200);self.assertTrue(f.engine.complete())
        self.assertEqual(f.engine.confirmed_memberships,60000)
        self.assertEqual(f.engine.aggregate_folds,len(f.engine.ledger))
        self.assertTrue(all(not v for v in f.engine.members.values()))
        self.assertEqual(set(f.engine.report()['dominant_counts']),{'R'+str(i) for i in range(9)})

    def test_resource_parsers(self):
        self.assertEqual(bytes_value('1.5GiB'),1610612736);self.assertEqual(bytes_value('42kB'),42000)
        self.assertIsNone(bytes_value('unknown'))
        row=parse_docker_stats({'CPUPerc':'125.0%','MemUsage':'1.5GiB / 20GiB','MemPerc':'7.5%','PIDs':'10'})
        self.assertEqual(row['cpu_percent'],125.);self.assertEqual(row['memory_used_bytes'],1610612736)
        g=gpu_rows('0, NVIDIA GPU, GPU-X, 25, 30, 4096, 8192, [N/A], 52\n')[0]
        self.assertIsNone(g['power_w']);self.assertEqual(g['memory_used_mib'],4096)
        summary=summarize([{'epoch_ms':1,'containers':{'test':{**row,'service':'kafka'}},'gpu':[g],'host':{},'errors':{}}],{'kafka':[{}]})
        self.assertFalse(summary['all_targets_sampled']);self.assertEqual(summary['service_valid_samples']['kafka'],1)
        self.assertEqual(set(summary['missing_services']),set(SERVICES)-{'kafka'})

    def test_scaling_plan(self):
        a=argparse.Namespace(suite='scaling',loads=[10,50,100,200],seeds=[42,43,44],bootstrap='localhost:9092',ksql_url='http://localhost:8088',mode='mixed_risk',users=18,steps=60,interval=10,jitter=.5,synchronized=False,warmup=1,timeout=300)
        rows=plan(a);self.assertEqual(len(rows),12)
        for r in rows:
            args=r['command'];self.assertNotIn('--synchronized',args)
            self.assertEqual(args[args.index('--publication-policy')+1],'state_change_ttl')
            self.assertEqual(args[args.index('--users')+1],str(r['users']))
            self.assertEqual(args[args.index('--steps')+1],'60')

if __name__=='__main__':unittest.main(verbosity=2)
