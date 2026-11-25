#!/usr/bin/env python3
"""P0 Kafka disorder experiment: source oracle vs ksqlDB CHANGES and old first-seen.

Isolated: only PRODUCES to raw_state_events_p0. Reads raw_state_events_p0 and
risk_windows_p0_changes_min1. Does NOT touch production topics, tables, or Docker.

NOT a production watermark proof and NOT real-time detection latency evaluation.
Cases: ordered, adjacent (bounded 5-sec swap), beyond_grace (very late record).
The final case is deliberately expected to expose a grace-related data gap and
is NOT a candidate for an unqualified correctness PASS.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'experiments'))
sys.path.insert(0, str(ROOT / 'rule_engine'))

from p0_closed_run_audit import (read_snapshot, audit_closed_run,
                                 expected_windows, extract_changes, parse_message)
from p0_guarded_eventtime import OrderedSemanticEngine
from state_store import StateStore
from rules import evaluate_rules

STEPS = 24
SIZE_MS = 25000
ADVANCE_MS = 5000
GRACE_MS = 5000


def test_values(i: int):
    stress = ([2] * 4 + [3, 5, 7, 9] + [9] * 4 + [3] * 12)[i]
    craving = ([2] * 12 + [3, 5, 7, 9] + [9] * 8)[i]
    return int(craving), int(stress)


def case_order(case: str):
    order = list(range(STEPS))
    if case == 'adjacent':
        # Each swap moves a 5-s event behind the adjacent later event.
        # For 25-s windows and 5-s grace this SHOULD stay admissible,
        # but ksqlDB behaviour is checked rather than assumed.
        for a, b in ((4, 5), (11, 12), (16, 17)):
            order[a], order[b] = order[b], order[a]
    elif case == 'beyond_grace':
        # Move t=10s to AFTER t=115s. Earlier windows can be closed and
        # the delayed event can be rejected by the upstream ksqlDB query.
        order.remove(2)
        order.append(2)
    elif case != 'ordered':
        raise ValueError(case)
    return order


def raw_event(run_id, user, base, i):
    cr, st = test_values(i)
    ts = base + i * ADVANCE_MS
    return {
        'event_id': f'{run_id}_{i:03d}', 'run_id': run_id,
        'user_id': user, 'timestamp': ts, 'sent_at_ms': ts,
        'event_type': 'ema_state', 'logical_step': i,
        'logical_minutes_per_step': 5.0,
        'craving': cr, 'stress': st, 'motivation': 7,
        'self_efficacy': 7, 'strategy_use': 3, 'receptivity': 1,
        'is_moving': 0, 'in_meeting': 0,
        'location_type': 'p0_disorder', 'scenario': 'p0_disorder_experiment',
    }


def publish_case(producer, case, pause_sec):
    uid = uuid.uuid4().hex[:10]
    run_id = f'p0_ooo_{case}_{uid}'
    user_id = f'p0_ooo_u_{uid}'
    base = (time.time_ns() // 1_000_000 // ADVANCE_MS) * ADVANCE_MS
    order = case_order(case)
    errors = []
    def on_delivery(err, msg):
        if err:
            errors.append(str(err))
    for i in order:
        event = raw_event(run_id, user_id, base, i)
        producer.produce('raw_state_events_p0', key=user_id.encode(),
                         value=json.dumps(event, separators=(',', ':')).encode(),
                         callback=on_delivery)
        producer.poll(0)
        if pause_sec:
            time.sleep(pause_sec)
    remaining = producer.flush(30)
    if remaining or errors:
        raise RuntimeError(f'Kafka delivery not confirmed: remaining={remaining}, errors={errors}')
    return dict(run_id=run_id, user_id=user_id, case=case, base_ms=base,
                count=STEPS, send_order=order)


def rule_sets_from_oracle(windows, cfg):
    engine = OrderedSemanticEngine(cfg, ADVANCE_MS, GRACE_MS, 2)
    for window in windows.values():
        status = engine.on_change(window)
        if status not in ('new', 'updated'):
            raise RuntimeError(f'Unexpected oracle input status: {status}')
    for group in sorted({key[:2] for key in windows}):
        end = max(key[3] for key in windows if key[:2] == group)
        engine.advance_verified_watermark(group[0], group[1], end + GRACE_MS + 1,
                                          proof='SOURCE-SNAPSHOT-ORACLE-TEST')
    emitted = engine.release()
    return {r: { (v['run_id'],v['user_id'],v['window_start_ms'],v['window_end_ms'])
                 for v in emitted if r in v['all_rules']} for r in ('R2','R3')}, emitted


def rule_sets_from_old_first_seen(updates, cfg):
    state = StateStore(cfg)
    matches = {'R2':set(), 'R3':set()}
    seen = 0
    for _, _, row in updates:
        if state.is_duplicate(row):
            continue
        seen += 1
        result = evaluate_rules(row, cfg, state)
        if result:
            rules = {c['rule_id'] for c in result['all_candidates']}
            key = (str(row['run_id']), str(row['user_id']),
                   int(row['window_start_ms']), int(row['window_end_ms']))
            for rule in matches:
                if rule in rules:
                    matches[rule].add(key)
    return matches, seen


def rule_sets_from_observed_latest(latest, cfg):
    # Archive-only replay. If Kafka discarded late data, this replay describes
    # the observed windows, not a semantically correct replacement.
    engine = OrderedSemanticEngine(cfg, ADVANCE_MS, GRACE_MS, 2)
    for window in latest.values():
        engine.on_change(window)
    for group in sorted({key[:2] for key in latest}):
        end = max(key[3] for key in latest if key[:2] == group)
        engine.advance_verified_watermark(group[0], group[1], end + GRACE_MS + 1,
                                          proof='ARCHIVE-ONLY-NOT-LIVE-WATERMARK')
    emitted = engine.release()
    return {r: {(v['run_id'],v['user_id'],v['window_start_ms'],v['window_end_ms'])
                for v in emitted if r in v['all_rules']} for r in ('R2','R3')}, emitted


def metrics(ref, predicted):
    tp=len(ref & predicted); fp=len(predicted-ref); fn=len(ref-predicted)
    p=tp/(tp+fp) if tp+fp else None
    r=tp/(tp+fn) if tp+fn else None
    f1=2*p*r/(p+r) if p is not None and r is not None and p+r else None
    return dict(tp=tp,fp=fp,fn=fn,precision=p,recall=r,f1=f1,
                expected_positives=len(ref),predicted_positives=len(predicted))


def evaluate_archive(consumer, case_info, cfg, timeout_sec):
    run_id = case_info['run_id']
    raw_msgs,_,raw_high = read_snapshot(consumer,'raw_state_events_p0', timeout_sec)
    chg_msgs,_,chg_high = read_snapshot(consumer,'risk_windows_p0_changes_min1',timeout_sec)
    source=[]
    for partition,offset,key,value in raw_msgs:
        obj=parse_message(key,value,is_ksql=False)
        if obj and obj.get('run_id')==run_id:
            source.append((partition,offset,obj))
    if len(source)!=STEPS:
        return dict(run_id=run_id,error='NOT_ALL_RAW_RECORDS',raw_found=len(source))
    expected = expected_windows(source,SIZE_MS,ADVANCE_MS)
    updates, latest = extract_changes(chg_msgs,run_id)
    if not latest:
        return dict(run_id=run_id,error='NO_CHANGELOG_YET',raw_found=len(source))
    audit = audit_closed_run(raw_msgs,chg_msgs,run_id,cfg,expected_raw=STEPS,
                             size_ms=SIZE_MS,advance_ms=ADVANCE_MS,
                             grace_ms=GRACE_MS,min_events=2)
    oracle,oracle_rows=rule_sets_from_oracle(expected,cfg)
    old,old_n=rule_sets_from_old_first_seen(updates,cfg)
    corrected,corr_rows=rule_sets_from_observed_latest(latest,cfg)
    per_rule={rule:dict(
        old_first_seen=metrics(oracle[rule],old[rule]),
        corrected_archive_replay=metrics(oracle[rule],corrected[rule]))
        for rule in oracle}
    return dict(**case_info, raw_found=len(source),
                expected_windows=len(expected),changelog_updates=len(updates),
                observed_windows=len(latest),
                source_archive_match=bool(audit['pass']),
                mismatch_count=audit['mismatch_count'],
                mismatch_examples=audit['mismatches'][:5],
                original_first_seen_evaluated_windows=old_n,
                oracle_evaluated_final_windows=len(oracle_rows),
                observed_latest_evaluated_windows=len(corr_rows),
                per_rule=per_rule,
                source_offsets_high=raw_high,changes_offsets_high=chg_high,
                caveat=('Rule conformance to independently folded raw data, not external behavioral validity. '
                        'The corrected replay uses a closed-run fence, NOT a live Kafka watermark. '
                        'If source_archive_match=false, do NOT treat observed latest states as correct.'),
                valid_correctness_evidence=bool(audit['pass']))


def run(args):
    from confluent_kafka import Consumer, Producer
    cfg = json.loads((ROOT/'rule_engine'/'config.json').read_text())
    producer=Producer({'bootstrap.servers':args.bootstrap,'acks':'all'})
    consumer=Consumer({'bootstrap.servers':args.bootstrap,
                       'group.id':'p0_disorder_reader_'+uuid.uuid4().hex,
                       'enable.auto.commit':False,'auto.offset.reset':'earliest'})
    report=[]
    out=Path(args.output)
    out.parent.mkdir(parents=True,exist_ok=True)
    try:
        for case in args.cases:
            info = publish_case(producer,case,args.pause)
            print('SENT',case,info['run_id'],'records=',STEPS,flush=True)
            end = time.monotonic()+args.max_wait
            state=None
            previous_updates=-1
            quiet_since=None
            while time.monotonic() < end:
                time.sleep(args.check_interval)
                result = evaluate_archive(consumer,info,cfg,args.read_timeout)
                if 'error' in result:
                    print('PENDING',case,result['error'],flush=True)
                    continue
                updates=result['changelog_updates']
                if updates != previous_updates:
                    previous_updates=updates;quiet_since=time.monotonic()
                elif quiet_since is not None and (time.monotonic()-quiet_since)>=args.quiet_sec:
                    state=result
                    break
                # No early acceptance before a quiet-period confirmation.
            if state is None:
                state=evaluate_archive(consumer,info,cfg,args.read_timeout)
                state['warning']='Observation did not reach a confirmed quiet period within max_wait'
            report.append(state)
            out.write_text(json.dumps(report,indent=2,ensure_ascii=False,default=str)+'\n')
            print('CASE_RESULT',json.dumps({
                'case':case,'run_id':info['run_id'],
                'source_archive_match':state.get('source_archive_match'),
                'mismatch_count':state.get('mismatch_count'),
                'R2':state.get('per_rule',{}).get('R2'),
                'R3':state.get('per_rule',{}).get('R3'),
                'error':state.get('error'),
            },ensure_ascii=False),flush=True)
        print('Saved:',out)
        print('NOTE: Corrected results are a closed-run archive replay, NOT a live watermark or live latency measurement.')
        return 0 if all('error' not in r for r in report) else 2
    finally:
        consumer.close()


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--cases',nargs='+',default=['ordered','adjacent'],
                    choices=['ordered','adjacent','beyond_grace'])
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--pause',type=float,default=0.12,
                    help='Wall-clock pause per event; not real-time latency validation')
    ap.add_argument('--check-interval',type=float,default=3.0)
    ap.add_argument('--quiet-sec',type=float,default=6.0)
    ap.add_argument('--max-wait',type=float,default=50.0)
    ap.add_argument('--read-timeout',type=int,default=60)
    ap.add_argument('--output',default='runs/p0_kafka_disorder_compare.json')
    args=ap.parse_args()
    if args.pause < 0 or args.max_wait<=0:
        ap.error('Invalid time values')
    sys.exit(run(args))


if __name__=='__main__':
    main()
