#!/usr/bin/env python3
"""Matched, sequential reasoning replay. No Kafka producer/consumer is started."""
import argparse
import collections
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import tarfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
ARCHIVE_SHA = '0df4a47535a286bce1a0f246743a0b8f1a16c792b11b5b4012e7ff8a76961880'
DIGESTS = {'fast': 'd84e1e38ee39effcc54c07565057c041992325c1aca40afe5e503d3c6d1370fb',
           'full': 'a80c4f17acd55265feec403c7aef86be0c25983ab279d83f3bcd3abbcb5b8b72'}
FILES = ['llm_reasoner/fast_llm_reasoner.py', 'llm_reasoner/llm_reasoner.py',
         'llm_reasoner/reasoning_scheduler.py', 'llm_reasoner/scheduler_policy.py', 'revision_runtime.py']

def sha(p):
    with open(p, 'rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()

def save(p, data):
    p.write_text(json.dumps(data, indent=2, allow_nan=False) + '\n')

def rubric(e):
    """Engineering expectations, not clinical labels or an independent expert assessment."""
    r, s = e['rule_id'], e['severity']
    if r == 'R0': return dict(decisions=['SUPPRESS'], urgency=[0,39], categories=[])
    if r in ('R7','R8'): return dict(decisions=['MONITOR','INTERVENE'], urgency=[0,100], categories=['craving_coping','stress_regulation'])
    cats = {'R1':['craving_coping','stress_regulation'], 'R2':['stress_regulation'], 'R3':['craving_coping'], 'R4':['craving_coping'], 'R5':['craving_coping'], 'R6':['stress_regulation']}[r]
    high = s in ('HIGH','VERY_HIGH')
    return dict(decisions=['INTERVENE'] if high else ['MONITOR','INTERVENE'], urgency=[60,100] if high else [0,100], categories=cats)

def grade(out, ref):
    decision = out.get('decision'); u = out.get('urgency')
    cats = {x.strip() for x in str(out.get('intervention_type','')).split(',')} - {'none',''}
    action = decision in ref['decisions']
    urgency = type(u) is int and ref['urgency'][0] <= u <= ref['urgency'][1]
    category = bool(cats) and cats <= set(ref['categories']) if decision == 'INTERVENE' else not cats
    return dict(decision=action, urgency=urgency, category=category, joint=action and urgency and category)

def plan(archive):
    if sha(archive) != ARCHIVE_SHA: raise ValueError('Frozen archive digest mismatch')
    groups = collections.defaultdict(list); configs = None; hashes = None; seeds = set()
    with tarfile.open(archive, 'r:gz') as t:
        for m in t:
            if not m.isfile() or not m.name.endswith('/report.json'): continue
            d = json.load(t.extractfile(m)); w = d['workload']
            if not d['pass'] or w['denial'] != 'drop': continue
            seeds.add(w['seed']); configs = d['configs']; hashes = d['source_hashes']
            for k in FILES:
                if sha(ROOT/k) != hashes[k]: raise ValueError('Source mismatch: '+k)
            for e in d['input']:
                groups[(e['rule_id'], e['severity'])].append((w['seed'], e))
    if seeds != {42,43,44} or len(groups) != 10: raise ValueError('Unexpected frozen strata')
    cases = []; rng = random.Random(505)
    for key, items in sorted(groups.items()):
        # Distinct model-visible evidence (exclude volatile CEP timing only for selection).
        seen = set(); unique = []
        rng.shuffle(items)
        for seed,e in items:
            ev = {k:v for k,v in e['evidence'].items() if k != 'ksql_latency_ms'}
            signature = json.dumps(ev,sort_keys=True)
            if signature not in seen: unique.append((seed,e)); seen.add(signature)
        # R0 can have fewer distinct inputs; retain actual occurrences, disclose repetition.
        selected = unique[:5]
        if len(selected)<5:
            ids = {e['semantic_event_id'] for _,e in selected}
            selected += [(s,e) for s,e in items if e['semantic_event_id'] not in ids][:5-len(selected)]
        if len(selected)!=5: raise ValueError('Insufficient stratum')
        for seed,e in selected:
            cases.append(dict(case_id=f'C{len(cases)+1:03}', seed=seed, event=e, reference=rubric(e), stratum=list(key), distinct_evidence_available=len(unique)))
    env = {role:{k:v for k,v in configs[role].items() if k.startswith('OLLAMA_') or k in ('MODEL','PROMPT_VERSION','SCHEMA_VERSION','CONNECT_TIMEOUT_SEC','READ_TIMEOUT_SEC','TIMEOUT_SEC')} for role in ('fast','full')}
    return dict(archive_sha256=ARCHIVE_SHA, selection_seed=505, cases=cases, configs=env, source_hashes={k:hashes[k] for k in FILES}, repetitions=3, scope='MATCHED_REASONER_REPLAY_NOT_CLINICAL_VALIDATION')

def run(p, outdir):
    import requests
    from llm_reasoner import reasoning_scheduler as sched
    import importlib
    modules={}; provenance={}
    for role, name in [('fast','fast_llm_reasoner'),('full','llm_reasoner')]:
        os.environ.update(p['configs'][role]); mod=importlib.import_module('llm_reasoner.'+name); modules[role]=mod
        base=mod.OLLAMA_URL.rsplit('/api/',1)[0]
        tags=requests.get(base+'/api/tags',timeout=10); tags.raise_for_status()
        matches=[m for m in tags.json()['models'] if m['name']==mod.MODEL and m['digest']==DIGESTS[role]]
        if len(matches)!=1: raise RuntimeError('Model digest mismatch '+role)
        version=requests.get(base+'/api/version',timeout=10); version.raise_for_status()
        provenance[role]=dict(model=matches[0],version=version.json())
    for cmd in [['nvidia-smi'],['docker','inspect','kafka-cep-prototype-ollama_full-1','kafka-cep-prototype-ollama_fast-1','--format','{{.Name}} {{.Image}}']]:
        r=subprocess.run(cmd,capture_output=True,text=True); provenance[cmd[0]]=dict(code=r.returncode,stdout=r.stdout,stderr=r.stderr)
    save(outdir/'environment.json',provenance)
    jobs=[(c,role,i) for c in p['cases'] for role in ('rule','fast','full') for i in range(1,4)]
    random.Random(506).shuffle(jobs)
    rows=[]
    with (outdir/'results.jsonl').open('x') as f:
        for c,role,i in jobs:
            e=c['event']; start=time.monotonic()
            if role=='rule': result=sched.build_bypass_output(e) or sched.build_rule_based_reasoning_output(e); status='ok'
            else:
                route='fast_llm' if role=='fast' else 'llm'
                result,status=modules[role].process_request_event(sched.build_request_payload(e,route))
            row=dict(case_id=c['case_id'],stratum=c['stratum'],role=role,repeat=i,status=status,elapsed_ms=(time.monotonic()-start)*1000,output=result,grade=grade(result,c['reference']))
            f.write(json.dumps(row,allow_nan=False)+'\n'); f.flush(); os.fsync(f.fileno()); rows.append(row)
            print('REPLAY',len(rows),'/',len(jobs),c['case_id'],role,status,flush=True)
    summary={}
    for role in ('rule','fast','full'):
        rs=[r for r in rows if r['role']==role]; non=[r for r in rs if r['stratum'][0]!='R0']; case_rows=collections.defaultdict(list)
        for r in non: case_rows[r['case_id']].append(r)
        summary[role]=dict(attempts=len(rs),execution_success=sum(r['status']=='ok' for r in rs),raw_schema_valid=None if role=='rule' else sum(r['output']['model_output_audit']['raw_schema_valid'] for r in rs),non_R0_attempts=len(non),non_R0_joint=sum(r['grade']['joint'] and r['status']=='ok' for r in non),non_R0_cases=len(case_rows),consistent_successful_cases=sum(all(r['status']=='ok' for r in rr) and len({(r['output']['decision'],r['output']['intervention_type']) for r in rr})==1 for rr in case_rows.values()))
    save(outdir/'summary.json',dict(pass_complete=len(rows)==len(jobs),summary=summary)); print('REVISION_DECISION_REPLAY_COMPLETE',len(rows),flush=True)

def main():
    a=argparse.ArgumentParser(); a.add_argument('--archive',type=Path,required=True); a.add_argument('--out',type=Path,required=True); a.add_argument('--execute',action='store_true'); a=a.parse_args()
    p=plan(a.archive); a.out.mkdir(parents=True,exist_ok=False); save(a.out/'plan.json',p)
    print('PLAN',len(p['cases']),'cases',collections.Counter(tuple(c['stratum']) for c in p['cases']),flush=True)
    if a.execute: run(p,a.out)

if __name__=='__main__': main()
