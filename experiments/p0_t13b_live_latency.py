#!/usr/bin/env python3
"""P0-T01-13B: one live P0 provisional-latency pilot with separate archive certification.

Writes ONLY to existing P0 isolated raw/marker topics and only with --execute.
Never publishes provisional/confirmed semantics and never changes ksqlDB queries.

Live measurement is synchronous, local-process monotonic elapsed time between a
raw producer enqueue and observation/evaluation of a corresponding CHANGES row.
It is NOT a Kafka broker-to-broker metric or a production JITAI latency SLA.
A subsequent producer seal + independent archive audit is reported separately;
its wallclock cost is NOT a continuous watermark or online confirmation delay.
"""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import statistics
import sys
import threading
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'experiments'))
sys.path.insert(0, str(ROOT / 'rule_engine'))
from p0_t13_provisional_shadow import ProvisionalSemanticShadow
from p0_run_completion_protocol import SealedProducer, RAW_TOPIC, MARKER_TOPIC
from p0_closed_run_audit import read_snapshot, parse_message
from p0_certify_run_scoped import validate_and_prepare_run_scoped
from p0_certified_run_pipeline import validate_bounds

CHANGES_TOPIC = 'risk_windows_p0_changes_min1'


def percentile(samples: list[float], fraction: float):
    if not samples:
        return None
    if not 0 <= fraction <= 1:
        raise ValueError('Invalid quantile')
    xs = sorted(samples)
    index = (len(xs) - 1) * fraction
    lo = int(index)
    hi = min(lo + 1, len(xs) - 1)
    return round(xs[lo] + (xs[hi] - xs[lo]) * (index - lo), 3)


def summarize(samples: list[float]):
    return {'n': len(samples), 'min_ms': round(min(samples), 3) if samples else None,
            'p50_ms': percentile(samples, 0.5),
            'p95_ms': percentile(samples, 0.95),
            'max_ms': round(max(samples), 3) if samples else None}


def source_to_transition_ms(observed_monotonic_ns: int, last_sent_at_ms: int, sources: dict):
    entry = sources.get(int(last_sent_at_ms))
    if entry is None:
        return None
    ms = (observed_monotonic_ns - entry['enqueue_mono_ns']) / 1e6
    if ms < 0:
        raise RuntimeError('SOURCE_CLOCK_ORDER_VIOLATION')
    return round(ms, 3)


def make_event(run_id, user_id, step, base_ms, sent_at_ms):
    # Adjacent 5-second event times; wallclock pacing is independent of event time.
    # Two low-risk events followed by four risk-rising observations.
    values = [(2,2,7,7), (4,4,6,6), (7,7,4,4),
              (9,8,2,3), (9,9,2,2), (8,9,2,2)]
    cr,stress,mot,se = values[step]
    return {'run_id':run_id, 'user_id':user_id,
            'event_id':f'{run_id}_{step:03d}', 'timestamp':base_ms+step*5000,
            'sent_at_ms':sent_at_ms, 'event_type':'ema_state',
            'logical_step':step, 'logical_minutes_per_step':5.0,
            'craving':cr,'stress':stress,'motivation':mot,'self_efficacy':se,
            'strategy_use':3,'receptivity':1,'is_moving':0,'in_meeting':0,
            'location_type':'p0_t13b_latency','scenario':'p0_t13b_live_provisional'}


def consumer_for_live(bootstrap, topic):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({'bootstrap.servers': bootstrap, 'group.id': 'p0_t13b_'+uuid.uuid4().hex,
                  'enable.auto.commit':False, 'enable.auto.offset.store':False,
                  'auto.offset.reset':'latest'})
    try:
        md = c.list_topics(topic, timeout=15)
        if topic not in md.topics or md.topics[topic].error:
            raise RuntimeError('CHANGES_TOPIC_NOT_AVAILABLE')
        assigned=[]; starts={}
        for part in sorted(md.topics[topic].partitions):
            low, high=c.get_watermark_offsets(TopicPartition(topic,part),timeout=10,cached=False)
            starts[str(part)]={'low':low,'high':high}
            assigned.append(TopicPartition(topic,part,high))
        c.assign(assigned)   # Assign at HIGH OFFSETS *before* starting raw producer.
        return c,starts
    except BaseException:
        c.close()
        raise


def producer_worker(bootstrap, run_id, user_id, base_ms, pace_sec, shared, lock):
    try:
        prod=SealedProducer(bootstrap,run_id,user_id)
        last_sent=-1
        for step in range(6):
            # Unique wallclock milliseconds for correlation to MAX(SENT_AT_MS).
            sent_at=max(time.time_ns()//1_000_000,last_sent+1)
            last_sent=sent_at
            event=make_event(run_id,user_id,step,base_ms,sent_at)
            enqueue_ns=time.monotonic_ns()
            with lock:
                shared['source_by_sent_ms'][sent_at]={'step':step,'enqueue_mono_ns':enqueue_ns,
                                                       'sent_at_ms':sent_at}
            partition,offset=prod.send(event)
            with lock:
                shared['raw_acks'].append({'step':step,'partition':partition,'offset':offset,
                                          'sent_at_ms':sent_at,
                                          'ack_after_enqueue_ms':round((time.monotonic_ns()-enqueue_ns)/1e6,3)})
            print('T13B_RAW_ACK',f'step={step}',f'partition={partition}',f'offset={offset}',flush=True)
            if step<5:
                time.sleep(pace_sec)
        t0=time.monotonic_ns()
        marker=prod.seal()
        with lock:
            shared['marker']=marker
            shared['seal_ack_mono_ns']=time.monotonic_ns()
            shared['seal_cost_ms']=round((shared['seal_ack_mono_ns']-t0)/1e6,3)
        print('T13B_RUN_SEALED',json.dumps({'run_id':run_id,'marker_id':marker['marker_id'],
                            'raw_count':marker['expected_raw']},sort_keys=True),flush=True)
    except BaseException as e:
        with lock:
            shared['producer_error']=f'{type(e).__name__}: {e}'
    finally:
        with lock:
            shared['producer_done']=True


def live_run(args, run_id, user_id, cfg):
    from confluent_kafka import Consumer
    shadow=ProvisionalSemanticShadow(cfg)
    consumer, starts=consumer_for_live(args.bootstrap,CHANGES_TOPIC)
    lock=threading.RLock()
    shared={'source_by_sent_ms':{},'raw_acks':[], 'producer_done':False,
            'producer_error':None,'marker':None,'seal_ack_mono_ns':None}
    base=(time.time_ns()//1_000_000//5000)*5000
    worker=threading.Thread(target=producer_worker,
                            args=(args.bootstrap,run_id,user_id,base,args.pace_sec,shared,lock),
                            name='t13b-p0-sealed-producer',daemon=False)
    observations=[]; transitions=[]; last_change_ns=None
    end_ns=time.monotonic_ns()+int(args.live_timeout_sec*1e9)
    worker.start()
    try:
        while time.monotonic_ns()<end_ns:
            msg=consumer.poll(0.25)
            if msg is not None:
                if msg.error():
                    raise RuntimeError(f'CHANGES_CONSUMER_ERROR: {msg.error()}')
                data=parse_message(msg.key(),msg.value(),is_ksql=True)
                if data is None or str(data.get('run_id'))!=run_id:
                    continue
                obs_ns=time.monotonic_ns()
                last_change_ns=obs_ns
                with lock:
                    source=dict(shared['source_by_sent_ms'])
                sent=int(data['last_sent_at_ms'])
                observed_latency=source_to_transition_ms(obs_ns,sent,source)
                start_ns=time.monotonic_ns()
                updates=shadow.on_change(msg.partition(),msg.offset(),data)
                done_ns=time.monotonic_ns()
                item={'partition':msg.partition(),'offset':msg.offset(),
                      'window_start_ms':int(data['window_start_ms']),
                      'window_end_ms':int(data['window_end_ms']),
                      'event_count':int(data['event_count']),
                      'source_sent_at_ms':sent,
                      'source_to_observe_ms':observed_latency,
                      'shadow_eval_ms':round((done_ns-start_ns)/1e6,3),
                      'transition_count':len(updates)}
                observations.append(item)
                for transition in updates:
                    t=dict(transition)
                    t['source_sent_at_ms']=sent
                    t['source_to_transition_ms']=source_to_transition_ms(done_ns,sent,source)
                    t['live_observed_monotonic_ns']=done_ns
                    transitions.append(t)
            with lock:
                done=shared['producer_done']
                err=shared['producer_error']
                last_source=max(shared['source_by_sent_ms'],default=None)
            if err:
                raise RuntimeError('PRODUCER_FAILED: '+err)
            saw_last=bool(last_source is not None and
                          any(x['source_sent_at_ms']==last_source for x in observations))
            if done and saw_last and last_change_ns is not None and \
                    (time.monotonic_ns()-last_change_ns)/1e9>=args.quiet_sec:
                break
        else:
            raise TimeoutError('LIVE_CHANGES_DID_NOT_SETTLE_BEFORE_TIMEOUT')
    finally:
        worker.join(timeout=20)
        consumer.close()
    with lock:
        if not shared['producer_done'] or shared['producer_error'] or shared['marker'] is None:
            raise RuntimeError('PRODUCER_DID_NOT_SEAL_SUCCESSFULLY')
        sources=dict(shared['source_by_sent_ms'])
        acks=list(shared['raw_acks'])
        marker=dict(shared['marker'])
        seal_ns=shared['seal_ack_mono_ns']
        seal_cost=shared['seal_cost_ms']
    live_new=[x for x in transitions if x['transition']=='PROVISIONAL_NEW']
    live_risk=[x for x in transitions if x['after_rule'] is not None]
    first_raw_ns=min(x['enqueue_mono_ns'] for x in sources.values())
    def first_elapsed(items):
        return round((min(x['live_observed_monotonic_ns'] for x in items)-first_raw_ns)/1e6,3) if items else None
    measured=[x['source_to_transition_ms'] for x in transitions if x['source_to_transition_ms'] is not None]
    revisions=[x['source_to_transition_ms'] for x in transitions
               if x['transition'] in ('PROVISIONAL_REVISE','PROVISIONAL_RETRACT')
               and x['source_to_transition_ms'] is not None]
    return {'run_id':run_id, 'user_id':user_id,'base_event_time_ms':base,
            'source_ack_count':len(acks),'source_acks':acks,
            'marker_id':marker['marker_id'], 'seal_ack_monotonic_ns':seal_ns,
            'seal_cost_ms':seal_cost, 'live_changes_start_offsets':starts,
            'live_changelog_updates':len(observations),
            'live_transition_counts':shadow.results(run_id)['transition_counts'],
            'live_transitions':transitions,
            'live_observations':observations,
            'live_source_to_transition_ms':summarize(measured),
            'live_revision_source_to_transition_ms':summarize(revisions),
            'first_provisional_from_first_raw_ms':first_elapsed(live_new),
            'first_risk_from_first_raw_ms':first_elapsed(live_risk),
            'shadow_evaluation_ms':summarize([x['shadow_eval_ms'] for x in observations]),
            'source_timestamp_match_count':sum(x['source_to_observe_ms'] is not None for x in observations),
            'shadow':shadow,
            'live_finished_monotonic_ns':time.monotonic_ns()}


def certify_archived_run(args, run_id, cfg, shadow):
    from confluent_kafka import Consumer
    c=Consumer({'bootstrap.servers':args.bootstrap,
                'group.id':'p0_t13b_archive_'+uuid.uuid4().hex,
                'enable.auto.commit':False,'enable.auto.offset.store':False,
                'auto.offset.reset':'earliest'})
    try:
        raw,lo,hi=read_snapshot(c,RAW_TOPIC,args.archive_timeout_sec)
        markers,ml,mh=read_snapshot(c,MARKER_TOPIC,args.archive_timeout_sec)
        changes,cl,ch=read_snapshot(c,CHANGES_TOPIC,args.archive_timeout_sec)
        bounds={RAW_TOPIC:(lo,hi), MARKER_TOPIC:(ml,mh), CHANGES_TOPIC:(cl,ch)}
        audit,events,certificate_id,seal=validate_and_prepare_run_scoped(
            raw,lo,hi,markers,run_id,changes,cfg)
        validate_bounds(c,bounds)
        if not audit['pass']:
            raise RuntimeError(f'ARCHIVE_MISMATCH: {audit.get("mismatches",[])[:4]}')
        comp=shadow.compare_certified_events(run_id,events)
        return {'audit_pass':True,'certificate_id':certificate_id,
                'marker_id':seal['marker_id'],
                'raw':audit['raw_event_count'],
                'evaluated_windows':audit['evaluated_finalized_windows'],
                'certified_events':len(events),
                'comparison':comp,
                'snapshot_high_offsets':{t:high for t,(_low,high) in bounds.items()}}
    finally:
        c.close()


def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--execute',action='store_true',help='Required to write to isolated P0 raw/marker topics')
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--pace-sec',type=float,default=0.8)
    ap.add_argument('--quiet-sec',type=float,default=3.0)
    ap.add_argument('--live-timeout-sec',type=float,default=55)
    ap.add_argument('--archive-timeout-sec',type=float,default=90)
    ap.add_argument('--report')
    args=ap.parse_args(argv)
    if not (0.2<=args.pace_sec<=5.0) or not (1<=args.quiet_sec<=15):
        ap.error('--pace-sec must be [0.2,5.0] and --quiet-sec [1,15]')
    if args.live_timeout_sec<10 or args.archive_timeout_sec<10:
        ap.error('Timeouts must be at least 10 seconds')
    if not args.execute:
        print('PLAN ONLY: T13-B live provisional latency, then independent sealed-run audit')
        print('Kafka writes ONLY when --execute:',RAW_TOPIC,'(6 raw records),',MARKER_TOPIC,'(1 seal)')
        print('READ existing',CHANGES_TOPIC,'from current end offsets BEFORE source producer starts')
        print('NO Kafka semantic publication, NO scheduler, NO new ksqlDB query, NO online watermark')
        print('Measures producer enqueue -> live provisional transitions by same-process monotonic clock;')
        print('after seal, separately measures archive certification computation (NOT online confirmation latency).')
        return 0
    token=uuid.uuid4().hex[:12]
    run_id='p0_sealed_t13b_'+token
    user_id='p0_sealed_user_t13b_'+token
    target=Path(args.report or f'runs/p0_t13b_live_{run_id}.json')
    target.parent.mkdir(parents=True,exist_ok=True)
    summary={'run_id':run_id,'pass':False,'published':False,
             'scope':'ISOLATED_P0_REAL_TIME_SHADOW; NO ONLINE WATERMARK'}
    try:
        cfg=json.loads((ROOT/'rule_engine'/'config.json').read_text())
        live=live_run(args,run_id,user_id,cfg)
        shadow=live.pop('shadow')
        started=time.monotonic_ns()
        certified=certify_archived_run(args,run_id,cfg,shadow)
        audit_ms=round((time.monotonic_ns()-started)/1e6,3)
        summary.update({'pass':bool(certified['comparison']['pass'] and certified['audit_pass']
                                    and live['source_ack_count']==6 and
                                    live['live_changelog_updates']>0 and
                                    live['source_timestamp_match_count']>0),
                        'live':live, 'archived_certification':certified,
                        'archive_verification_wall_ms':audit_ms,
                        'confirmation_latency_ms':None,  # no online confirmation was implemented
                        'published':False,
                        'warning':'Observed latency on lab host only; archival audit is NOT a continuous confirmation watermark'})
        print('T13B_LIVE_RESULT',json.dumps({'run_id':run_id,'pass':summary['pass'],
             'raw':live['source_ack_count'],
             'changelog_updates':live['live_changelog_updates'],
             'transition_counts':live['live_transition_counts'],
             'first_provisional_from_first_raw_ms':live['first_provisional_from_first_raw_ms'],
             'first_risk_from_first_raw_ms':live['first_risk_from_first_raw_ms'],
             'source_to_transition_latency':live['live_source_to_transition_ms'],
             'revision_latency':live['live_revision_source_to_transition_ms']},sort_keys=True),flush=True)
        print('T13B_ARCHIVE_RESULT',json.dumps({'run_id':run_id,
             'audit_pass':certified['audit_pass'],
             'agreement_pass':certified['comparison']['pass'],
             'certified_events':certified['certified_events'],
             'archive_verification_wall_ms':audit_ms,
             'confirmation_latency_ms':None,
             'published':False},sort_keys=True),flush=True)
    except BaseException as exc:
        summary['error']=f'{type(exc).__name__}: {exc}'
        print('T13B_FAIL',json.dumps({'run_id':run_id,'error':summary['error'],
                                  'published':False},sort_keys=True),file=sys.stderr,flush=True)
    target.write_text(json.dumps(summary,indent=2,sort_keys=True,ensure_ascii=False)+'\n')
    print('REPORT',str(target),flush=True)
    return 0 if summary['pass'] else 2

if __name__=='__main__':
    raise SystemExit(main())
