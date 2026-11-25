#!/usr/bin/env python3
"""Safe P0 EMIT FINAL closure diagnostic using NEW 1-partition topic and NEW CTAS queries.

Requires experiments/p0_isolated_grace_sweep.py, p0_closed_run_audit.py,
p0_kafka_disorder_compare.py and confluent_kafka from earlier P0 kits.

This is an EVENT-TIME QUERY CLOSURE TEST, NOT a production watermark,
not end-of-run flushing, not a streaming latency or JITAI test.
No DROP, DELETE, production-topic write, or Docker action.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import Consumer, Producer

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'experiments'))
from p0_isolated_grace_sweep import DDL_STREAM, DDL_TABLE, post_ksql, is_running
from p0_closed_run_audit import read_snapshot, extract_changes, parse_message
from p0_kafka_disorder_compare import raw_event

TARGET_SIZE_MS = 25_000
HOP_MS = 5_000


def closure_threshold_ms(base_ms: int, grace_sec: int) -> int:
    return base_ms + TARGET_SIZE_MS + grace_sec * 1000


def queries_for(stream: str, token: str):
    """Match exact aggregation expression, differing only in grace/output mode."""
    output=[]
    for alias, grace, mode in [('c5', 5, 'CHANGES'), ('f5', 5, 'FINAL'), ('f60', 60, 'FINAL')]:
        table=f'P0_EF_{token}_{alias.upper()}'
        topic=f'p0_ef_{token.lower()}_{alias}'
        sql=DDL_TABLE.format(table=table,topic=topic,stream=stream,grace=grace)
        if mode == 'FINAL':
            assert sql.endswith('EMIT CHANGES;')
            sql=sql[:-len('EMIT CHANGES;')]+'EMIT FINAL;'
        output.append(dict(alias=alias,grace_sec=grace,emit=mode,table=table,topic=topic,sql=sql))
    return output


def provision(args, token, manifest, save):
    source_stream=f'P0_EF_{token}_SRC'
    source_topic=f'p0_ef_{token.lower()}_raw'
    manifest['source_stream']=source_stream
    manifest['source_topic']=source_topic
    manifest['queries']=[]
    save()
    post_ksql(args.ksql_url,DDL_STREAM.format(stream=source_stream,topic=source_topic))
    print('CREATED SOURCE',source_stream,source_topic,flush=True)
    for spec in queries_for(source_stream,token):
        sql=spec.pop('sql')
        # This is the exact settings recipe already used successfully in grace sweep.
        settings=("SET 'auto.offset.reset'='earliest';\n"
                  "SET 'cache.max.bytes.buffering'='0';\n"
                  "SET 'ksql.streams.commit.interval.ms'='50';\n")
        result=post_ksql(args.ksql_url,settings+sql)
        ids=[x.get('commandStatus',{}).get('queryId') for x in result if x.get('commandStatus',{}).get('queryId')]
        if len(ids)!=1:
            raise RuntimeError(f'No unique query ID for {spec["table"]}: {result}')
        spec['query_id']=ids[0]
        manifest['queries'].append(spec)
        save()
        print('CREATED QUERY',spec['alias'],spec['query_id'],spec['topic'],flush=True)
    deadline=time.monotonic()+args.startup_timeout
    while time.monotonic() < deadline:
        if all(is_running(args.ksql_url,q['query_id']) for q in manifest['queries']):
            break
        time.sleep(1)
    else:
        raise TimeoutError('Queries not RUNNING; aborting BEFORE raw data delivery')
    time.sleep(args.warmup_sec)


def publish(args, source_topic, run_id, user_id, base_ms, step):
    producer=Producer({'bootstrap.servers':args.bootstrap,'acks':'all'})
    problems=[]
    def cb(err,msg):
        if err: problems.append(str(err))
    e=raw_event(run_id,user_id,base_ms,step)
    # sent_at_ms records the actual test publish time; timestamp is synthetic event time.
    e['sent_at_ms']=int(time.time_ns()//1_000_000)
    e['scenario']='p0_emit_final_closure_diagnostic'
    producer.produce(source_topic,key=user_id.encode(),value=json.dumps(e,separators=(',',':')).encode(),callback=cb)
    remain=producer.flush(15)
    if remain or problems:
        raise RuntimeError(f'Failed to publish step={step}: remaining={remain}, errors={problems}')
    print('SENT',step,'event_ts_offset_sec=',step*5,flush=True)


def query_state(args, manifest):
    c=Consumer({'bootstrap.servers':args.bootstrap,
                'group.id':'p0_ef_reader_'+uuid.uuid4().hex[:12],
                'enable.auto.commit':False,
                'auto.offset.reset':'earliest'})
    try:
        state={}
        for q in manifest['queries']:
            msgs,_,high=read_snapshot(c,q['topic'],args.scan_timeout)
            updates,latest=extract_changes(msgs,manifest['run_id'])
            target_key=(manifest['run_id'],manifest['user_id'],manifest['base_time_ms'],
                        manifest['base_time_ms']+TARGET_SIZE_MS)
            target=[row for _,_,row in updates
                    if (str(row.get('run_id')),str(row.get('user_id')),
                        int(row.get('window_start_ms',-1)),int(row.get('window_end_ms',-1)))==target_key]
            target_latest=latest.get(target_key)
            state[q['alias']]={'query_id':q['query_id'],'topic':q['topic'],
                               'topic_high_offsets':high,'run_update_rows':len(updates),
                               'distinct_run_windows':len(latest),
                               'target_emissions':len(target),
                               'target_event_count':int(target_latest['event_count']) if target_latest else None,
                               'target_raw_rows':target}
        return state
    finally:
        c.close()


def stage_ok(stage, state):
    change=state['c5']; f5=state['f5']; f60=state['f60']
    if stage=='before':
        return change['target_event_count']==3 and f5['target_emissions']==0 and f60['target_emissions']==0
    if stage=='after40':
        return (change['target_event_count']==3 and
                f5['target_emissions']==1 and f5['target_event_count']==3 and
                f60['target_emissions']==0)
    if stage=='after100':
        return (f5['target_emissions']==1 and f5['target_event_count']==3 and
                f60['target_emissions']==1 and f60['target_event_count']==3)
    raise ValueError(stage)


def observe(args, manifest, stage, save):
    deadline=time.monotonic()+args.stage_timeout
    state=None
    while time.monotonic() < deadline:
        state=query_state(args,manifest)
        summary={a:{'rows':s['run_update_rows'],'target_emissions':s['target_emissions'],
                    'target_count':s['target_event_count'], 'high_offsets':s['topic_high_offsets']}
                 for a,s in state.items()}
        print('OBSERVE',stage,json.dumps(summary,sort_keys=True),flush=True)
        if stage_ok(stage,state):
            manifest['stages'].append({'stage':stage,'pass':True,'state':state})
            save()
            print('PASS',stage,flush=True)
            return True
        time.sleep(args.poll_sec)
    manifest['stages'].append({'stage':stage,'pass':False,'state':state})
    save()
    print('FAIL',stage,'--- inspect query IDs/status, topic high offsets, and report.',flush=True)
    return False


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--ksql-url',default='http://localhost:8088')
    ap.add_argument('--startup-timeout',type=float,default=50)
    ap.add_argument('--warmup-sec',type=float,default=3)
    ap.add_argument('--scan-timeout',type=float,default=12)
    ap.add_argument('--stage-timeout',type=float,default=35)
    ap.add_argument('--poll-sec',type=float,default=2)
    ap.add_argument('--output',default=None)
    args=ap.parse_args()
    token=uuid.uuid4().hex[:8].upper()
    out=Path(args.output or f'runs/p0_emit_final_probe_{token.lower()}.json')
    out.parent.mkdir(parents=True,exist_ok=True)
    base_ms=(time.time_ns()//1_000_000//HOP_MS)*HOP_MS
    run_id=f'p0_emit_final_{token.lower()}'
    user_id=f'p0_emit_final_user_{token.lower()}'
    manifest={'test':'P0-T01 EMIT FINAL event-time closure diagnostic',
              'safety':'ALL NEW TOPICS AND QUERY NAMES; NO DELETE; NO PROD WRITES',
              'not_proven':'This does not prove runtime run-end flushing or authoritative cross-partition watermarks',
              'run_id':run_id,'user_id':user_id,'base_time_ms':base_ms,
              'target_window_start_ms':base_ms,
              'target_window_end_ms':base_ms+TARGET_SIZE_MS,
              'close_thresholds_ms':{'f5':closure_threshold_ms(base_ms,5),
                                     'f60':closure_threshold_ms(base_ms,60)},
              'stages':[]}
    def save():
        out.write_text(json.dumps(manifest,indent=2,sort_keys=True)+'\n')
    save()
    try:
        provision(args,token,manifest,save)
        for i in (0,2,4):
            publish(args,manifest['source_topic'],run_id,user_id,base_ms,i)
        if not observe(args,manifest,'before',save):
            return 2
        publish(args,manifest['source_topic'],run_id,user_id,base_ms,8) # +40 seconds
        if not observe(args,manifest,'after40',save):
            return 3
        publish(args,manifest['source_topic'],run_id,user_id,base_ms,20) # +100 seconds
        if not observe(args,manifest,'after100',save):
            return 4
        manifest['pass']=True
        save()
        print('PASS: EMIT FINAL emits ONLY after event-time window closure in this isolated single-key test.',flush=True)
        print('IMPORTANT: newest windows remain open if input stream-time stops; this is NOT run-end flushing.',flush=True)
        return 0
    except Exception as exc:
        manifest['error']=repr(exc)
        save()
        print('ERROR',repr(exc),flush=True)
        return 5
    finally:
        print('REPORT:',out,flush=True)
        print('Queries/topics were NOT deleted. Consult the manifest for exact names.',flush=True)


if __name__=='__main__':
    sys.exit(main())
