#!/usr/bin/env python3
"""Pure tests of live detector integration; no real broker or model calls."""
import copy
import unittest
from test_revision_upstream import Fixture, CONFIG, BASE, raw
from rule_engine.trajectory import PrefixIndex, raw_evidence, rising
from revision_trajectory_audit import verify_trajectory


def config(mode):
    c=copy.deepcopy(CONFIG)
    c['confirmed_pipeline'].update(trajectory_mode=mode,state_precision='continuous')
    return c


def fixture(mode,values,ts=None,order=None):
    ts=ts or [BASE+i*10000 for i in range(len(values))]
    order=order or list(range(len(values)))
    f=Fixture(config=config(mode))
    for i,step in enumerate(order):
        f.add(raw('user_1',i,ts[step],stress=values[step],craving=values[step],scenario='stress_rising'))
    f.marker('user_1',True);f.fold('user_1');f.release()
    return f


class Tests(unittest.TestCase):
    def test_strict_threshold(self):
        self.assertTrue(rising([3,4,5]));self.assertFalse(rising([3,3,5]));self.assertFalse(rising([3,5,4]));self.assertFalse(rising([3,4,4.99]))

    def test_actual_pipeline_all_methods(self):
        for mode in ('hopping','disjoint','raw'):
            f=fixture(mode,[2,3.2,4.4,5.6,6.8]);a=verify_trajectory(f.engine.report())
            self.assertTrue(a['pass_']);self.assertEqual(a['mode'],mode)
            if mode!='hopping':
                self.assertGreater(a['rules']['R2']['unique_within_target_supports'],0)
                self.assertGreater(a['rules']['R3']['unique_candidate_supports'],0)
                for r in f.engine.ledger:
                    for v in r.get('trajectory_evidence',{}).values():
                        ids=[eid for g in v['support_event_ids'] for eid in g]
                        self.assertEqual(len(ids),len(set(ids)))

    def test_event_time_order_not_arrival_order(self):
        for mode in ('raw','disjoint'):
            f=fixture(mode,[2,3.2,4.4,5.6],order=[1,0,3,2]);a=verify_trajectory(f.engine.report())
            self.assertGreater(a['rules']['R2']['candidate_windows'],0)
            for row in f.engine.ledger:
                for ev in row.get('trajectory_evidence',{}).values():
                    if ev['matched']:
                        self.assertLessEqual(max(t for g in ev['support_timestamps_ms'] for t in g),row['aggregate']['last_event_ts_ms'])
                        self.assertTrue(rising(ev['values']))

    def test_no_future_or_equal_timestamp_as_extra_point(self):
        e=[raw('user_1',i,BASE+t,stress=x) for i,(t,x) in enumerate([(0,2),(10000,3),(10000,6),(20000,7),(30000,9)])]
        idx=PrefixIndex([(0,i,v) for i,v in enumerate(e)])
        a=raw_evidence('raw',idx,BASE+10000)['R2'];self.assertFalse(a['matched']);self.assertEqual(a['unavailable_reason'],'INSUFFICIENT_DISTINCT_TIMESTAMPS')
        a=raw_evidence('raw',idx,BASE+20000)['R2'];self.assertEqual(a['values'],[2.,6.,7.]);self.assertEqual(a['support_event_ids'],[['user_1:0'],['user_1:2'],['user_1:3']])

    def test_gap_and_empty_bin(self):
        e=[raw('user_1',i,BASE+t,stress=x) for i,(t,x) in enumerate([(0,1),(20000,4),(40000,8)])]
        idx=PrefixIndex([(0,i,v) for i,v in enumerate(e)])
        self.assertEqual(raw_evidence('raw',idx,BASE+40000)['R2']['unavailable_reason'],'OBSERVATION_GAP')
        self.assertEqual(raw_evidence('disjoint',idx,BASE+40000)['R2']['unavailable_reason'],'EMPTY_DISJOINT_BIN')

    def test_prefix_no_unverified_suffix_and_cross_user(self):
        f=Fixture(('user_1','user_2'),config=config('raw'))
        for i,x in enumerate([2,4,6,9,10]):
            for u in ('user_1','user_2'):f.add(raw(u,i,BASE+i*10000,stress=x if u=='user_1' else 2))
        # Online marker certifies prefix ending at 30s; already consumed raw at 40s is not eligible.
        for u in ('user_1','user_2'):
            f.marker(u,count=4);f.fold(u)
        f.release();self.assertTrue(f.engine.ledger)
        for r in f.engine.ledger:
            for v in r.get('trajectory_evidence',{}).values():
                self.assertTrue(all(e.startswith(r['user_id']+':') and not e.endswith(':4') for g in v['support_event_ids'] for e in g))
        for u in ('user_1','user_2'):f.marker(u,True)
        f.release();self.assertTrue(f.engine.complete());verify_trajectory(f.engine.report())

    def test_no_scene_labels_in_detector_and_precedence(self):
        f=Fixture(config=config('raw'))
        for i,x in enumerate([2,4,6]):f.add(raw('user_1',i,BASE+i*10000,stress=x,receptivity=0 if i==2 else 1,scenario=('baseline','stress_rising','relapse_risk')[i]))
        f.marker('user_1',True);f.fold('user_1');f.release();a=verify_trajectory(f.engine.report())
        matches=[r for r in f.engine.ledger if 'R2' in r['all_rules']];self.assertTrue(matches);self.assertTrue(all(r['dominant_rule']=='R0' for r in matches));self.assertGreater(a['rules']['R2']['cross_episode_candidate_windows'],0)

    def test_independent_audit_detects_tampering(self):
        f=fixture('raw',[2,4,6,8]);r=f.engine.report()
        ev=next(x['trajectory_evidence']['R2'] for x in r['window_ledger'] if x.get('trajectory_evidence',{}).get('R2',{}).get('matched'))
        ev['values'][0]+=0.5
        with self.assertRaises(AssertionError):verify_trajectory(r)

    def test_matrix_plan(self):
        from argparse import Namespace
        from revision_evaluation_matrix import plan
        a=Namespace(suite='trajectory',loads=[18],users=18,seeds=[42,43,44],schedule_seed=2026,mode='sustained_risk',bootstrap='localhost:9092',ksql_url='http://localhost:8088',steps=48,interval=10,jitter=.5,warmup=1,timeout=300,synchronized=False)
        rows=plan(a);self.assertEqual(len(rows),9)
        for row in rows:
            args=row['command'];self.assertEqual(args[args.index('--trajectory-mode')+1],row['profile']);self.assertEqual(args[args.index('--seed')+1],'2026');self.assertEqual(args[args.index('--behavior-seed')+1],str(row['seed']))

if __name__=='__main__':unittest.main(verbosity=2)
