#!/usr/bin/env python3
"""P1-T04A: isolated deterministic multi-route QUEUE MODEL calibrated by P1-T03 Ollama samples.

Reads frozen P1-T02 workload + T03 measurements. Uses exact scheduler ASTs for
score and route, no Kafka/Docker/Ollama/network calls. This is an IDEALIZED
model, not a replica of production's async Kafka routing or LLM queues.
"""
from __future__ import annotations
import argparse
import ast
from collections import Counter, deque
from copy import deepcopy
import hashlib
import heapq
import json
from pathlib import Path
import re
from typing import Dict, Any

from p1_scheduler_baseline import (canonical, coalesce_common, dataset_digest,
                                    get_compose_config, load_project_score, stats, validate_events)

POLICIES = ('fifo_fixed_routes', 'priority_fixed_routes',
            'hybrid_routing', 'priority_full_only')
SCHEMA = 'p1-t04a-empirical-ollama-multipool-offline-v1'
DEFAULT_T03 = {
    ('full', 1): 'runs/p1_t03/direct_both_c1_10samples.json',
    ('full', 2): 'runs/p1_t03/direct_both_c2_pilot.json',
    ('fast', 1): 'runs/p1_t03/direct_both_c1_10samples.json',
    ('fast', 2): 'runs/p1_t03/direct_both_c2_pilot.json',
    ('fast', 3): 'runs/p1_t03/direct_fast_c3_pilot.json',
}


def sha(obj):
    return hashlib.sha256(canonical(obj).encode('utf-8')).hexdigest()


def load_route(path):
    """Load production routing function unmodified, with default FORCE_ROUTE disabled."""
    src = Path(path).read_text(encoding='utf-8')
    parsed = ast.parse(src, filename=str(path))
    matches = [n for n in parsed.body if isinstance(n, ast.FunctionDef) and n.name == 'choose_route_with_score']
    if len(matches) != 1:
        raise ValueError('Need exactly one choose_route_with_score in project source')
    m = ast.fix_missing_locations(ast.Module(body=[deepcopy(matches[0])], type_ignores=[]))
    namespace = {'Dict': Dict, 'Any': Any, 'FORCE_ROUTE': ''}
    exec(compile(m, str(path), 'exec'), namespace)
    return namespace['choose_route_with_score'], {'routing_function_lines': [matches[0].lineno, matches[0].end_lineno]}


def compose_fast_config(path):
    content = Path(path).read_text(encoding='utf-8')
    blocks = {}
    current = None
    for line in content.splitlines():
        m = re.match(r'^  ([a-zA-Z_][\w-]*):\s*$', line)
        if m:
            current = m.group(1)
            blocks[current] = []
        elif current:
            blocks[current].append(line)
    def read(service, key):
        text = '\n'.join(blocks.get(service, []))
        vals = re.findall(r'^\s{6,}' + re.escape(key) + r':\s*(.*?)\s*$', text, re.M)
        if len(vals) != 1:
            raise ValueError(f'Missing/ambiguous {service}.{key} in Compose')
        return float(vals[0].strip().strip('"\''))
    return {
        'full_workers': int(read('llm_reasoner', 'MAX_WORKERS')),
        'fast_workers': int(read('fast_llm_reasoner', 'MAX_WORKERS')),
        'full_rate': read('reasoning_scheduler', 'MAX_LLM_REQUESTS_PER_SEC'),
        'fast_rate': read('reasoning_scheduler', 'MAX_FAST_LLM_REQUESTS_PER_SEC'),
    }


def read_calibration(paths, full_source, fast_source):
    """Use only successful, measured client wall-times; guard stale code/prompt and route mixing."""
    sources = {
        'full': hashlib.sha256(Path(full_source).read_bytes()).hexdigest(),
        'fast': hashlib.sha256(Path(fast_source).read_bytes()).hexdigest(),
    }
    samples = {}
    fingerprints = {}
    provenance = {}
    for (route, concurrency), path in paths.items():
        report = json.loads(Path(path).read_text(encoding='utf-8'))
        if report.get('schema') != 'p1-t03-direct-ollama-service-v1' or not report.get('pass'):
            raise ValueError(f'Invalid/unpassed P1-T03 report {path}')
        if int(report.get('concurrency_per_route', -1)) != concurrency:
            raise ValueError(f'P1-T03 concurrency mismatch {path}')
        if route not in report.get('route_order', []):
            raise ValueError(f'Missing route {route}: {path}')
        if report.get('source_sha256', {}).get(route) != sources[route]:
            raise ValueError(f'LLM code differs from calibration measurement: {route} {path}')
        fingerprint = report.get('prompt_sha256', {}).get(route)
        if not fingerprint:
            raise ValueError(f'No prompt SHA for {route}: {path}')
        if route in fingerprints and fingerprints[route] != fingerprint:
            raise ValueError(f'Prompt changed across {route} calibrations')
        fingerprints[route] = fingerprint
        vals = [float(s['client_wall_ms']) for s in report['samples']
                if s.get('route') == route and s.get('phase') == 'measure'
                and s.get('ok') is True and s.get('json_valid') is True]
        expected = int(report.get('repeats_per_route', 0))
        if len(vals) != expected or expected < 5 or any(v <= 0 for v in vals):
            raise ValueError(f'Calibration incomplete/faulty {route} c{concurrency}: {path}')
        # Sort to make raw JSON sample record order irrelevant.
        samples[route, concurrency] = tuple(sorted(vals))
        provenance[f'{route}_c{concurrency}'] = {
            'file': str(path), 'sha256': hashlib.sha256(Path(path).read_bytes()).hexdigest(),
            'samples': len(vals), 'client_wall_p50_ms': stats(vals)['p50_ms'],
            'client_wall_p95_ms': stats(vals)['p95_ms'],
        }
    return samples, provenance


def deterministic_duration(event_id, route, busy_after_assign, samples):
    key = (route, busy_after_assign)
    if key not in samples:
        raise ValueError(f'No empirical calibration for {key}')
    values = samples[key]
    h = hashlib.sha256(f'{event_id}|{route}|{busy_after_assign}|t04a-v1'.encode()).digest()
    return values[int.from_bytes(h[:8], 'big') % len(values)]


def route_for(policy, e, now, score_fn, choose_fn, fixed_routes):
    if policy == 'priority_full_only':
        return 'full'
    if policy in ('fifo_fixed_routes', 'priority_fixed_routes'):
        return fixed_routes[e['event_id']]
    elapsed_sec = max(0.0, (now - float(e['arrival_ms'])) / 1000)
    route = choose_fn(e, score_fn(e, waiting_sec=elapsed_sec))
    return 'full' if route == 'llm' else route


def run_model(events, policy, settings, scores, score_fn, choose_fn):
    if policy not in POLICIES:
        raise ValueError(policy)
    events = validate_events(events)
    candidates, coalesced = coalesce_common(events, settings['coalesce_ms'])
    outcomes = {eid: {'status': status} for eid, status in coalesced.items()}
    fixed_routes = {}
    for e in events:
        p = choose_fn(e, score_fn(e, waiting_sec=0.0))
        fixed_routes[e['event_id']] = 'full' if p == 'llm' else p
    pending = []
    inflight = []
    active = {'full': 0, 'fast_llm': 0}
    recent = {'full': deque(), 'fast_llm': deque()}
    route_counts = Counter()
    previous_by_user = {}
    index = 0
    clock = 0.0
    sequence = 0
    peak_waiting = 0
    peak_active = {'full': 0, 'fast_llm': 0}
    eps = 1e-7
    max_steps = 100000
    step = 0

    def resolve(e, status, now=None, **kwargs):
        if e['event_id'] in outcomes:
            raise AssertionError(f'Double resolution: {e["event_id"]}')
        d = {'status': status}
        if now is not None:
            d['resolution_ms'] = round(now, 3)
        d.update(kwargs)
        outcomes[e['event_id']] = d

    while index < len(candidates) or pending or inflight:
        step += 1
        if step > max_steps:
            raise RuntimeError('Model did not converge')
        while inflight and inflight[0][0] <= clock + eps:
            end, _, event, start, route, duration = heapq.heappop(inflight)
            active[route] -= 1
            resolve(event, 'COMPLETED', end, route=route,
                    start_ms=round(start, 3), duration_ms=round(duration, 3),
                    queue_wait_ms=round(start - event['ready_ms'], 3),
                    e2e_ms=round(end - float(event['arrival_ms']), 3))
        while index < len(candidates) and float(candidates[index]['ready_ms']) <= clock + eps:
            event = candidates[index]
            index += 1
            if policy == 'hybrid_routing' and settings['drop_low'] and event['severity'] == 'LOW':
                resolve(event, 'DROP_LOW', clock)
                continue
            if policy == 'hybrid_routing' and settings['filter_medium'] and event['severity'] == 'MEDIUM' and len(pending) >= settings['medium_threshold']:
                resolve(event, 'DROP_MEDIUM_PRESSURE', clock)
                continue
            if len(pending) >= settings['max_pending']:
                resolve(event, 'DROP_OVERFLOW', clock)
                continue
            if sum(x['user_id'] == event['user_id'] for x in pending) >= settings['max_per_user']:
                resolve(event, 'DROP_PER_USER', clock)
                continue
            pending.append(event)
            peak_waiting = max(peak_waiting, len(pending))
        made_progress = False
        while pending:
            options = []
            for e in pending:
                if policy == 'hybrid_routing' and settings['cooldown_ms'] > 0:
                    if previous_by_user.get(e['user_id'], float('-inf')) + settings['cooldown_ms'] > clock + eps:
                        continue
                route = route_for(policy, e, clock, score_fn, choose_fn, fixed_routes)
                if route not in ('full', 'fast_llm', 'rule_based', 'drop'):
                    raise ValueError(f'Unexpected routing decision {route!r}')
                if route in active and active[route] >= settings[f'{route}_workers']:
                    continue
                if policy.startswith('fifo'):
                    ordering = (e['ready_ms'], e['event_id'])
                else:
                    ordering = (-score_fn(e, waiting_sec=max(0., (clock-e['arrival_ms'])/1000)), e['ready_ms'], e['event_id'])
                options.append((ordering, e, route))
            if not options:
                break
            _, e, route = min(options, key=lambda pair: pair[0])
            pending.remove(e)
            made_progress = True
            if route == 'drop':
                resolve(e, 'DROP_ROUTE', clock, route=route)
                continue
            if route == 'rule_based':
                duration = settings['rule_based_ms']
                resolve(e, 'COMPLETED', clock + duration, route=route,
                        start_ms=round(clock, 3), duration_ms=duration,
                        queue_wait_ms=round(clock-e['ready_ms'], 3),
                        e2e_ms=round(clock+duration-e['arrival_ms'], 3))
                route_counts[route] += 1
                continue
            limit = settings[f'{route}_rate']
            q = recent[route]
            while q and q[0] <= clock - 1000 + eps:
                q.popleft()
            if len(q) >= limit:
                resolve(e, 'DROP_RATE_LIMIT', clock, route=route)
                continue
            q.append(clock)
            previous_by_user[e['user_id']] = clock
            active[route] += 1
            peak_active[route] = max(peak_active[route], active[route])
            duration = deterministic_duration(e['event_id'], route, active[route], scores)
            sequence += 1
            route_counts[route] += 1
            heapq.heappush(inflight, (clock+duration, sequence, e, clock, route, duration))
        if index >= len(candidates) and not pending and not inflight:
            break
        next_times = []
        if index < len(candidates) and candidates[index]['ready_ms'] > clock + eps:
            next_times.append(float(candidates[index]['ready_ms']))
        if inflight and inflight[0][0] > clock + eps:
            next_times.append(inflight[0][0])
        if pending and policy == 'hybrid_routing':
            for e in pending:
                due = previous_by_user.get(e['user_id'], float('-inf')) + settings['cooldown_ms']
                if due > clock + eps and due != float('inf'):
                    next_times.append(due)
        if not next_times:
            raise RuntimeError('No progress possible, pending=' + str(len(pending)))
        new_clock = min(next_times)
        if new_clock <= clock + eps:
            raise RuntimeError('time failed to advance')
        clock = new_clock
    if set(outcomes) != {e['event_id'] for e in events}:
        raise AssertionError('Unaccounted event IDs')
    counts = Counter(v['status'] for v in outcomes.values())
    completed = [v for v in outcomes.values() if v['status'] == 'COMPLETED']
    high = [e for e in events if e['severity'] in ('HIGH', 'VERY_HIGH')]
    high_completed = sum(outcomes[e['event_id']]['status'] == 'COMPLETED' for e in high)
    return {
        'policy': policy, 'input_count': len(events), 'input_digest': dataset_digest(events),
        'accounted_for': True, 'statuses': dict(sorted(counts.items())),
        'completed': len(completed), 'completion_rate': round(len(completed)/len(events), 6),
        'high_severity_completion_rate': round(high_completed / len(high), 6) if high else None,
        'completed_e2e_ms': stats([v['e2e_ms'] for v in completed]),
        'completed_wait_ms': stats([v['queue_wait_ms'] for v in completed]),
        'route_dispatches': dict(sorted(route_counts.items())),
        'peak_waiting': peak_waiting, 'peak_active': peak_active,
        'outcomes': outcomes,
    }


def load_inputs(args):
    compose = get_compose_config(args.compose)
    caps = compose_fast_config(args.compose)
    settings = {
        'coalesce_ms': 1000*compose['COALESCE_SEC'],
        'max_pending': int(compose['MAX_PENDING']),
        'max_per_user': int(compose['MAX_PENDING_PER_USER']),
        'medium_threshold': int(compose['DROP_MEDIUM_WHEN_PENDING_GE']),
        'filter_medium': bool(compose['ENABLE_PRIORITY_FILTER']),
        'drop_low': bool(compose['DROP_LOW_ALWAYS']),
        'cooldown_ms': 1000*compose['USER_COOLDOWN_SEC'] if compose['ENABLE_USER_COOLDOWN'] else 0,
        'full_workers': caps['full_workers'], 'fast_llm_workers': caps['fast_workers'],
        'full_rate': caps['full_rate'], 'fast_llm_rate': caps['fast_rate'],
        'rule_based_ms': 0.1,  # assumed instantaneous deterministic processing, NOT measured
    }
    score_fn, score_prov = load_project_score(args.scheduler_source)
    route_fn, route_prov = load_route(args.scheduler_source)
    workload = validate_events([json.loads(line) for line in Path(args.workload).read_text(encoding='utf-8').splitlines() if line.strip()])
    calibrations = {
        ('full', 1): args.c1, ('full', 2): args.c2,
        ('fast_llm', 1): args.c1, ('fast_llm', 2): args.c2,
        ('fast_llm', 3): args.c3,
    }
    paths = {(('full' if key[0]=='full' else 'fast'), key[1]):path for key,path in calibrations.items()}
    scores, provenance = read_calibration(paths, args.full_source, args.fast_source)
    model_scores = {(('full' if route=='full' else 'fast_llm'), concurrent): samples
                    for (route, concurrent), samples in scores.items()}
    if settings['full_workers'] != 2 or settings['fast_llm_workers'] != 3:
        raise ValueError('This pilot requires Compose full workers=2 and fast workers=3 matching T03')
    return workload, settings, score_fn, route_fn, score_prov | route_prov, model_scores, provenance


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--execute', action='store_true', help='Run read-only offline model; default validates inputs and previews only')
    p.add_argument('--workload', default='runs/p1_load_sweep/workload_r3_s41.jsonl')
    p.add_argument('--compose', default='docker-compose.yml')
    p.add_argument('--scheduler-source', default='llm_reasoner/reasoning_scheduler.py')
    p.add_argument('--full-source', default='llm_reasoner/llm_reasoner.py')
    p.add_argument('--fast-source', default='llm_reasoner/fast_llm_reasoner.py')
    p.add_argument('--c1', default=DEFAULT_T03[('full',1)])
    p.add_argument('--c2', default=DEFAULT_T03[('full',2)])
    p.add_argument('--c3', default=DEFAULT_T03[('fast',3)])
    p.add_argument('--output', default='runs/p1_t04a_calibrated_r3_s41.json')
    args = p.parse_args()
    workload, settings, score_fn, route_fn, provenance, scores, calibration = load_inputs(args)
    print('T04A_INPUT', canonical({'events':len(workload),'digest':dataset_digest(workload),
                                  'settings': settings, 'calibration':calibration}))
    if not args.execute:
        print('T04A_DRY_RUN no Kafka/Ollama calls; add --execute to simulate')
        return 0
    policies = {p:run_model(workload,p,settings,scores,score_fn,route_fn) for p in POLICIES}
    if len({r['input_digest'] for r in policies.values()}) != 1 or not all(r['accounted_for'] for r in policies.values()):
        raise AssertionError('Policy conservation/input mismatch')
    report = {'schema':SCHEMA,'interpretation':'OFFLINE queue model with empirical T03 samples; NOT measured Kafka/LLM throughput, and not production Scheduler execution',
              'assumptions':['Workers are independent per route; production Kafka request queue is not modeled',
                             'Ollama duration drawn from empirical concurrency-tiers at dispatch; ignores changes in concurrency during request',
                             'Fast and full models share physical GPU; cross-model interference is NOT modeled',
                             'Current scheduler uses async Kafka enqueues; offline simulated backpressure differs',
                             'LLM schema validity/decision quality and downstream reasoner dedup are NOT modeled',
                             'Rule-based service time fixed at assumed 0.1 ms, not measured',
                             'No real deadline expiration; completion rate is a simulated service outcome',
                             'Priority full-only uses more expensive model and is a resource comparison, NOT quality-equivalent'],
              'score_source': provenance,
              'compose_sha256': hashlib.sha256(Path(args.compose).read_bytes()).hexdigest(),
              'workload_file': str(args.workload),'workload_digest':dataset_digest(workload),
              'calibration':calibration, 'settings':settings,'policies':policies}
    out = Path(args.output)
    if out.exists():
        raise FileExistsError(f'Refusing to overwrite result: {out}')
    out.parent.mkdir(parents=True,exist_ok=True)
    out.write_text(json.dumps(report,indent=2,sort_keys=True,ensure_ascii=False)+'\n',encoding='utf-8')
    for key, val in policies.items():
        print('T04A_POLICY_RESULT',canonical({'policy':key,'completed':val['completed'],
                'completion_rate':val['completion_rate'],
                'high_severity_completion_rate':val['high_severity_completion_rate'],
                'p95_completed_e2e_ms':val['completed_e2e_ms']['p95_ms'],
                'route_dispatches':val['route_dispatches'],
                'peak_waiting':val['peak_waiting'], 'accounted_for':val['accounted_for']}))
    print('T04A_REPORT',out)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
