#!/usr/bin/env python3
"""06C3A: paired offline parameter screening, not a live system experiment.

Replay the actual rule evaluator on verified historical raw observations. For
changed windows, use independent window membership/fold, not fabricated CEP
records. No Kafka, Ollama or scheduler. Scenario labels only score results.
"""
import argparse
import copy
import csv
import hashlib
import itertools
import json
from collections import Counter, defaultdict
from pathlib import Path, PurePosixPath
import sys
import tarfile

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from rule_engine.trajectory import PrefixIndex, raw_evidence
from rule_engine.window_contract import membership_keys, aggregate_members, compare_windows, LATEST_FIELDS
from rule_engine.state_store import ConfirmedStateStore
from rule_engine.rules import evaluate_rules
from revision_trajectory_audit import verify_trajectory
from revision_runtime import write_json_atomic

BASE=dict(size_ms=25000,advance_ms=5000,min_count=2,delta=2.0,max_gap_ms=15000,points=3,risk_shift=0.,stride=1,phase=0)
TARGETS={'R2':'stress_rising','R3':'craving_rising'}
CONFIG=json.loads((ROOT/'rule_engine/config.json').read_text())

def sha_file(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(1024*1024),b''):h.update(block)
    return h.hexdigest()

def profiles():
    arms={'baseline':dict(BASE)}
    for delta,gap in itertools.product((1.5,2.,2.5),(10000,15000,20000)):
        if (delta,gap)!=(2.,15000):arms[f'delta_{delta}_gap_{gap//1000}']={**BASE,'delta':delta,'max_gap_ms':gap}
    for name,key,values in [('points','points',(2,4)),('window_ms','size_ms',(15000,35000)),('advance_ms','advance_ms',(10000,)),('min_count','min_count',(3,)),('risk_shift','risk_shift',(-.5,.5))]:
        for v in values:arms[f'{name}_{v}']={**BASE,key:v}
    for phase in (0,1):arms[f'downsample_2_phase_{phase}']={**BASE,'stride':2,'phase':phase}
    return arms

def shifted_config(shift):
    c=copy.deepcopy(CONFIG)
    for k,v in c['thresholds'].items():
        # Positive shift is more restrictive: high thresholds rise, low fall.
        c['thresholds'][k]=v+(2*shift if k=='combined_very_high_sum' else -shift if k.endswith(('_low','_very_low')) else shift)
    return c

def episode(e):return (e['user_id'],e['scenario_onset_ms'],e['scenario'])

def load_archive(path):
    # Stream archive once. Reject duplicates for consumed names; no extraction.
    entries={};matrix=None;wanted={};seen=set()
    with tarfile.open(path,'r|gz') as t:
        for m in t:
            if not m.isfile():continue
            if m.name in seen:raise ValueError('Duplicate archive entry '+m.name)
            seen.add(m.name)
            if m.name.startswith('runs/matrix_') and m.name.endswith('/matrix.json'):
                if matrix is not None:raise ValueError('Multiple matrices')
                matrix=json.load(t.extractfile(m))
                assert matrix['pass'] and matrix['suite']=='disorder' and len(matrix['runs'])==27
                for e in matrix['runs']:
                    if e['profile']!='delay0_g5':continue
                    assert e['pass'];p='runs/'+PurePosixPath(e['run_path']).parent.name+'/'
                    for f in ('report.json','source.json','upstream.json'):wanted[p+f]=(e['seed'],f,e['report_sha256'])
            elif m.name in wanted:
                seed,f,expected=wanted[m.name];b=t.extractfile(m).read()
                if f=='report.json':assert hashlib.sha256(b).hexdigest()==expected
                entries.setdefault(seed,{})[f]=json.loads(b)
    assert matrix is not None and set(entries)=={42,43,44}
    for seed,files in sorted(entries.items()):
        assert set(files)=={'source.json','upstream.json','report.json'}
        source,up,report=(files[k] for k in ('source.json','upstream.json','report.json'))
        assert source['pass_'] and up['complete'] and report['pass']
        assert source['behavior_seed']==seed and source['disorder_sec']==0 and source['precision']=='continuous'
        assert source['users']==18 and source['steps']==48 and len(source['raw'])==864
        assert report['source_hashes']==matrix['source_hashes']
        assert [(r['offset'],r['value']) for r in source['raw']]==[(r['offset'],r['value']) for r in up['raw']]
        assert [(r['offset'],r['value']) for r in source['markers']]==[(r['offset'],r['value']) for r in up['markers']]
        assert [r['value'] for r in up['generated']]==report['input']==[r['value'] for r in report['records']['input']]
        assert verify_trajectory(up)['pass_']
    return entries,matrix['source_hashes']

def screen(up,p,verify_baseline=False):
    full=[(0,r['offset'],r['value']) for r in up['raw']]
    selected=[r for r in full if r[2]['logical_step']%p['stride']==p['phase']]
    by_user=defaultdict(list);groups=defaultdict(list);by_id={}
    for row in selected:
        e=row[2];by_user[e['user_id']].append(row);by_id[e['event_id']]=e
        for k in membership_keys(e,p['size_ms'],p['advance_ms']):groups[k].append(row)
    index={u:PrefixIndex(rows) for u,rows in by_user.items()}
    states={};c=shifted_config(p['risk_shift']);counts=Counter();dominants=Counter();candidates=Counter()
    archive_rows={(r['run_id'],r['user_id'],r['window_start_ms'],r['window_end_ms']):r for r in up['window_ledger']}
    use_archive=p['size_ms']==up.get('window_size_ms',25000) and p['advance_ms']==up.get('window_advance_ms',5000) and p['stride']==1
    if use_archive:assert set(groups)==set(archive_rows)
    if verify_baseline:
        assert use_archive and (p['min_count'],p['delta'],p['max_gap_ms'],p['points'],p['risk_shift'])==(up.get('min_event_count',2),up.get('trajectory_delta',2.),up.get('trajectory_max_gap_ms',15000),3,0.)
    emitted={r['value']['semantic_event_id']:r['value'] for r in up['generated']}
    all_ep={episode(r[2]) for r in full};retained_ep={episode(r[2]) for r in selected}
    target_ep={rule:{e for e in all_ep if e[2]==phase} for rule,phase in TARGETS.items()}
    risk_ep={e for e in all_ep if e[2]!='baseline'}
    covered=defaultdict(set);unique=defaultdict(set);unique_within=defaultdict(set);details=defaultdict(Counter)
    dominant_risk=set();timing={};risk_timing={};severity=Counter()
    for k,members in sorted(groups.items()):
        tag,u,start,end=k;row=aggregate_members(k,members);latest=max(members,key=lambda r:(r[2]['timestamp'],r[1]))[2]
        for field in LATEST_FIELDS:row['latest_'+field]=latest[field]
        if use_archive:
            old=archive_rows[k];assert not compare_windows({k:row},{k:old['aggregate']})
            # Keep exact actual broker averages in all same-window arms.
            row=dict(old['aggregate'])
        if row['event_count']<p['min_count']:
            counts['low_count']+=1
            if verify_baseline:assert old['outcome']=='LOW_COUNT_FILTERED' and not old['all_rules']
            continue
        counts['evaluated']+=1
        # All rows are from the complete verified finite source. PrefixIndex
        # bounds every support by the anchor timestamp, never a future point.
        ev=raw_evidence('raw',index[u],latest['timestamp'],delta=p['delta'],max_gap_ms=p['max_gap_ms'],points=p['points'])
        for evidence in ev.values():
            assert all(t<=latest['timestamp'] for g in evidence['support_timestamps_ms'] for t in g)
        state=states.setdefault(u,ConfirmedStateStore(c,tag,u,p['advance_ms']))
        result=evaluate_rules(row,c,state,trajectory_evidence=ev)
        rules=[x['rule_id'] for x in result['all_candidates']] if result else []
        dominant=result['rule_id'] if result else None
        if verify_baseline:
            assert ev==old['trajectory_evidence'] and rules==old['all_rules'] and dominant==old['dominant_rule'],(u,start,rules,old['all_rules'])
            assert old['outcome']==('MATCH' if result else 'NO_MATCH')
            if result:
                published=emitted[old['semantic_event_id']]
                assert (published['rule_id'],published['severity'],published['semantic_type'])==(dominant,result['severity'],result['semantic_type'])
        candidates.update(rules)
        if result:
            counts['matched']+=1;dominants[dominant]+=1;severity[result['severity']]+=1
            ep=episode(latest)
            if dominant!='R0' and ep in risk_ep:
                dominant_risk.add(ep);risk_timing[ep]=min(risk_timing.get(ep,float('inf')),end-ep[1])
        for rule,evidence in ev.items():
            d=details[rule]
            assert evidence['matched']==(rule in rules)
            d['evaluated_windows']+=1
            if evidence['unavailable_reason']:d['unavailable_'+evidence['unavailable_reason']]+=1
            if not evidence['matched']:continue
            d['candidate_windows']+=1;d['dominant_windows']+=int(dominant==rule)
            ids=tuple(x for g in evidence['support_event_ids'] for x in g);unique[rule].add(ids)
            episodes={episode(by_id[x]) for x in ids}
            if len(episodes)>1:d['cross_episode_windows']+=1
            elif next(iter(episodes)) in target_ep[rule]:
                ep=next(iter(episodes));d['within_target_windows']+=1;d['within_target_dominant_windows']+=int(dominant==rule)
                covered[rule].add(ep);unique_within[rule].add(ids)
                timing[rule,ep]=min(timing.get((rule,ep),float('inf')),end-ep[1])
            else:d['within_other_episode_windows']+=1
    if verify_baseline:
        assert dict(candidates)==up['candidate_counts'] and dict(dominants)==up['dominant_counts']
        assert counts['matched']==len(up['generated'])
    return dict(raw_observations=len(selected),windows=len(groups),counts=dict(counts),dominants=dict(dominants),candidates=dict(candidates),severity=dict(severity),risk_episodes=len(risk_ep),retained_risk_episodes=len(risk_ep&retained_ep),risk_episodes_with_non_R0_dominant=len(dominant_risk),risk_episodes_with_non_R0_dominant_window_end_by_30s=sum(t<=30000 for t in risk_timing.values()),rules={rule:{**{k:details[rule][k] for k in ('evaluated_windows','candidate_windows','dominant_windows','within_target_windows','within_target_dominant_windows','cross_episode_windows','within_other_episode_windows','unavailable_OBSERVATION_GAP','unavailable_INSUFFICIENT_DISTINCT_TIMESTAMPS')},'unique_supports':len(unique[rule]),'unique_within_target_supports':len(unique_within[rule]),'target_episodes':len(target_ep[rule]),'retained_target_episodes':len(target_ep[rule]&retained_ep),'covered_target_episodes':len(covered[rule]),'covered_by_window_end_30s':sum(t<=30000 for (r,ep),t in timing.items() if r==rule)} for rule in TARGETS})

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--archive',type=Path,required=True);p.add_argument('--out',type=Path,required=True);a=p.parse_args()
    if not __debug__:p.error('Run without -O')
    a.out.mkdir(parents=True,exist_ok=False)
    out=a.out/'screen.json';result=dict(pass_=False,scope='OFFLINE_FINAL_WINDOW_AND_RULE_COUNTERFACTUAL_NOT_LIVE_CEP_OR_INTERVENTION_TIMING',archive_sha256=sha_file(a.archive),profiles=profiles(),runs=[],source_hashes={p:sha_file(ROOT/p) for p in ('experiments/revision_parameter_screen.py','rule_engine/trajectory.py','rule_engine/rules.py','rule_engine/state_store.py','rule_engine/window_contract.py','rule_engine/config.json')})
    try:
        entries,result['historical_source_hashes']=load_archive(a.archive)
        for seed,files in sorted(entries.items()):
            up=files['upstream.json']
            for name,params in profiles().items():
                row=screen(up,params,verify_baseline=name=='baseline');row.update(seed=seed,profile=name,parameters=params)
                result['runs'].append(row)
                print('PARAMETER_SCREEN',seed,name,'R2',row['rules']['R2']['covered_target_episodes'],'R3',row['rules']['R3']['covered_target_episodes'],'matched',row['counts'].get('matched',0),flush=True)
        assert len(result['runs'])==len(profiles())*3
        flat=[]
        for r in result['runs']:
            row={k:r[k] for k in ('seed','profile','raw_observations','windows','risk_episodes','retained_risk_episodes','risk_episodes_with_non_R0_dominant','risk_episodes_with_non_R0_dominant_window_end_by_30s')}
            row.update(r['parameters']);row.update({k:r['counts'].get(k,0) for k in ('low_count','evaluated','matched')})
            for rule,metrics in r['rules'].items():row.update({rule+'_'+k:v for k,v in metrics.items()})
            for rule in ('R0','R1','R2','R3','R4','R5','R6','R7','R8'):
                row['dominant_'+rule]=r['dominants'].get(rule,0);row['candidate_'+rule]=r['candidates'].get(rule,0)
            flat.append(row)
        with (a.out/'screen.csv').open('x',newline='') as f:
            w=csv.DictWriter(f,fieldnames=list(flat[0]));w.writeheader();w.writerows(flat)
        result['pass_']=True
    finally:write_json_atomic(out,result)
    print('REVISION_06C3A_PARAMETER_SCREEN_PASS',len(result['runs']),flush=True)

if __name__=='__main__':main()
