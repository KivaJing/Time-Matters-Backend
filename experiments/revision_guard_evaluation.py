#!/usr/bin/env python3
"""Re-evaluate the exact frozen Revision 05 cases using the guarded runtime.
Historical results, current pre-guard decisions, and delivered decisions remain separate.
"""
import argparse
import collections
import json
from pathlib import Path
import subprocess
import tarfile
from revision_decision_quality import ROOT, FILES, sha, save, run, grade
from revision_runtime import SEMANTIC_GUARD_VERSION

FROZEN_SHA = 'a88b8d7ade273cf6640bee61823bb37141e347b45b691906aaf3fa8c39ed1767'


def load_frozen(path):
    if sha(path) != FROZEN_SHA:
        raise ValueError('Revision 05 archive SHA256 mismatch')
    with tarfile.open(path, 'r:gz') as t:
        def read(name):
            return t.extractfile(name).read()
        plan = json.loads(read('runs/revision05_quality/plan.json'))
        if plan != json.loads(read('runs/revision05_plan/plan.json')):
            raise ValueError('Frozen plan mismatch')
        baseline = [json.loads(l) for l in read('runs/revision05_quality/results.jsonl').splitlines()]
    expected = {(c['case_id'], role, i) for c in plan['cases'] for role in ('rule','fast','full') for i in range(1,4)}
    actual = {(r['case_id'],r['role'],r['repeat']) for r in baseline}
    if len(plan['cases']) != 50 or len(baseline) != 450 or len(actual) != 450 or actual != expected:
        raise ValueError('Unexpected frozen case/job set')
    refs = {c['case_id']: c['reference'] for c in plan['cases']}
    if any(grade(r['output'], refs[r['case_id']]) != r['grade'] for r in baseline):
        raise ValueError('Frozen grading mismatch')
    return plan, baseline


def comparison(plan, baseline, current):
    def key(r): return (r['case_id'], r['role'], r['repeat'])
    old = {key(r):r for r in baseline}
    if len(current) != 450 or {key(r) for r in current} != set(old):
        raise ValueError('Replay incomplete or duplicate')
    cases = {c['case_id']:c for c in plan['cases']}
    summary = {}
    for role in ('rule','fast','full'):
        rows = [r for r in current if r['role'] == role]
        results = {}
        for scope in ('all','non_R0','R0'):
            subset = [r for r in rows if scope == 'all' or (r['stratum'][0]=='R0') == (scope=='R0')]
            c = collections.Counter(); reasons = collections.Counter(); case_results = collections.defaultdict(list)
            for r in subset:
                before = old[key(r)]; ref = cases[r['case_id']]['reference']; out = r['output']
                c['attempts'] += 1; c['historical_joint'] += before['grade']['joint'] and before['status']=='ok'
                c['post_guard_joint_all_attempts'] += r['grade']['joint']
                c['post_guard_joint_successful'] += r['grade']['joint'] and r['status']=='ok'
                c['execution_success'] += r['status']=='ok'
                g = out.get('model_output_audit',{}).get('semantic_guard')
                if role != 'rule':
                    if not g or g['version'] != SEMANTIC_GUARD_VERSION: raise ValueError('Missing actual runtime guard')
                    if any(out[k] != v for k,v in g['after'].items()): raise ValueError('Guard result mismatch')
                    c['raw_schema_valid'] += out['model_output_audit']['raw_schema_valid']
                    c['current_pre_guard_joint_successful'] += grade(g['before'],ref)['joint'] and r['status']=='ok'
                    c['guard_changed'] += g['changed']; reasons.update(g['reasons'])
                case_results[r['case_id']].append(r)
            c['cases'] = len(case_results)
            c['all_three_joint_successful_cases'] = sum(all(r['grade']['joint'] and r['status']=='ok' for r in rr) for rr in case_results.values())
            results[scope] = dict(counts=dict(c), guard_reasons=dict(reasons))
        summary[role] = results
    return summary


def main():
    a=argparse.ArgumentParser(); a.add_argument('--archive',type=Path,required=True); a.add_argument('--out',type=Path,required=True); a.add_argument('--execute',action='store_true'); a=a.parse_args()
    plan,baseline=load_frozen(a.archive)
    a.out.mkdir(parents=True,exist_ok=False)
    save(a.out/'plan.json',plan)
    sources = FILES + ['intervention/intervention_engine.py','experiments/revision_decision_quality.py','experiments/revision_guard_evaluation.py','experiments/revision_downstream_smoke.py']
    save(a.out/'guard_provenance.json',dict(version=SEMANTIC_GUARD_VERSION, frozen_archive_sha256=FROZEN_SHA,
         actual_source_hashes={k:sha(ROOT/k) for k in sources}, git_head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),
         git_status=subprocess.check_output(['git','status','--short'],cwd=ROOT,text=True)))
    print('FROZEN_MATCHED_PLAN',len(plan['cases']),flush=True)
    if a.execute:
        run(plan,a.out)
        current=[json.loads(l) for l in (a.out/'results.jsonl').read_text().splitlines()]
        save(a.out/'guard_comparison.json',comparison(plan,baseline,current))
        print('REVISION_GUARD_REPLAY_COMPLETE',len(current),flush=True)

if __name__ == '__main__': main()
