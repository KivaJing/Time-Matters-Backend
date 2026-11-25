#!/usr/bin/env python3
"""One-shot dense event-time EMIT FINAL diagnostic, isolated from the existing P0 topics.

By default prints the plan (no side effects).
--execute creates exactly one NEW 1-partition source topic, one source stream,
and one minimal COUNT(*)/EMIT FINAL table/query, then publishes exactly 25
synthetic events at 5-second event-time intervals. It compares the output to a
closed-run reference. Does NOT touch existing queries/topics or Docker.
--check PATH re-reads an existing report/query, sends no messages and creates nothing.

This is a diagnostic of this ksqlDB deployment, not a production watermark test.
"""
from __future__ import annotations
import argparse
import json
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import Producer, Consumer

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'experiments'))
from p0_closed_run_audit import read_snapshot, parse_message, extract_changes, expected_windows
from p0_isolated_grace_sweep import post_ksql, is_running

COUNT = 25
STEP_MS = 5000
SIZE_MS = 25000
GRACE_MS = 5000


def stream_sql(stream, source_topic):
    return f'''CREATE STREAM {stream} (
 EVENT_ID STRING, RUN_ID STRING, USER_ID STRING, TIMESTAMP BIGINT,
 EVENT_TYPE STRING, LOGICAL_STEP INT, LOGICAL_MINUTES_PER_STEP DOUBLE,
 CRAVING INT, STRESS INT, MOTIVATION INT, SELF_EFFICACY INT,
 STRATEGY_USE INT, RECEPTIVITY INT, IS_MOVING INT, IN_MEETING INT,
 LOCATION_TYPE STRING, SCENARIO STRING, SENT_AT_MS BIGINT
) WITH (KAFKA_TOPIC='{source_topic}', VALUE_FORMAT='JSON',
        TIMESTAMP='TIMESTAMP', PARTITIONS=1);'''


def final_sql(stream, table, output_topic):
    return f'''CREATE TABLE {table}
WITH (KAFKA_TOPIC='{output_topic}', VALUE_FORMAT='JSON',
      KEY_FORMAT='JSON', PARTITIONS=1, REPLICAS=1) AS
SELECT RUN_ID RUN_ID, USER_ID USER_ID,
       WINDOWSTART WINDOW_START_MS, WINDOWEND WINDOW_END_MS,
       COUNT(*) EVENT_COUNT
FROM {stream}
WINDOW HOPPING (SIZE 25 SECONDS, ADVANCE BY 5 SECONDS,
                GRACE PERIOD 5 SECONDS)
GROUP BY RUN_ID, USER_ID
EMIT FINAL;'''


def events(run_id, user_id, base):
    for i in range(COUNT):
        yield {
            'event_id':f'{run_id}_{i:03d}', 'run_id':run_id,
            'user_id':user_id, 'timestamp':base+i*STEP_MS,
            'event_type':'ema_state', 'logical_step':i,
            'logical_minutes_per_step':5.0,
            'craving':2+(i%3), 'stress':2+(i%4),
            'motivation':7,'self_efficacy':7,
            'strategy_use':3,'receptivity':1,'is_moving':0,
            'in_meeting':0,'location_type':'p0_dense',
            'scenario':'p0_emit_final_dense_test',
            'sent_at_ms':time.time_ns()//1_000_000,
        }


def save(path, report):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(report,indent=2,ensure_ascii=False,default=str)+'\n')


def query_info(url, qid):
    r=post_ksql(url,f'EXPLAIN {qid};')
    obj=next((x.get('queryDescription') for x in r if x.get('queryDescription')), None)
    if not obj:
        return {'explain_response':r}
    info={'state':obj.get('state'),'query_errors':obj.get('queryErrors'), 'tasks':[]}
    for task in obj.get('tasksMetadata',[]):
        for off in task.get('topicOffsets',[]):
            p=off.get('topicPartitionEntity',{})
            info['tasks'].append({'task':task.get('taskId'),'topic':p.get('topic'),
                                  'partition':p.get('partition'),'committed':off.get('committedOffset'),
                                  'end':off.get('endOffset')})
    return info


def read_topic(bootstrap, topic, wait_sec=15):
    c=Consumer({'bootstrap.servers':bootstrap,
                'group.id':'p0_dense_reader_'+uuid.uuid4().hex[:10],
                'enable.auto.commit':False})
    try:
        return read_snapshot(c,topic,wait_sec)
    finally:
        c.close()


def check(args, report, output):
    raw_msgs, raw_low, raw_high = read_topic(args.bootstrap,report['source_topic'],args.read_timeout)
    raw=[]
    for p,o,key,value in raw_msgs:
        evt=parse_message(key,value,is_ksql=False)
        if evt and evt.get('run_id')==report['run_id']:
            raw.append((p,o,evt))
    if len(raw)!=COUNT:
        raise RuntimeError(f'Incomplete source snapshot: expected {COUNT}, got {len(raw)}, topic bounds low={raw_low} high={raw_high}')
    expected=expected_windows(raw, SIZE_MS, STEP_MS)
    stream_time=max(int(r[2]['timestamp']) for r in raw)
    eligible={k:int(v['event_count']) for k,v in expected.items() if int(k[3])+GRACE_MS < stream_time}
    msgs, lows, highs=read_topic(args.bootstrap,report['output_topic'],args.read_timeout)
    updates,latest=extract_changes(msgs, report['run_id'])
    observed={k:int(v['event_count']) for k,v in latest.items()}
    missing=[{'key':list(k),'count':v} for k,v in eligible.items() if k not in observed]
    wrong=[{'key':list(k),'expected':v,'actual':observed[k]} for k,v in eligible.items() if k in observed and v!=observed[k]]
    extra=[{'key':list(k),'count':v} for k,v in observed.items() if k not in eligible]
    target=(report['run_id'],report['user_id'],report['base_ms'],report['base_ms']+SIZE_MS)
    status=query_info(args.ksql_url,report['query_id'])
    ready=bool(status.get('state')=='RUNNING' and len(raw)==COUNT)
    finished=ready and not (missing or wrong or extra) and len(observed)==len(eligible)
    report.update({'raw_seen':len(raw),'source_high':raw_high,
                   'stream_time_ms':stream_time,'expected_closed_windows':len(eligible),
                   'observed_final_windows':len(observed),'output_high':highs,
                   'target_expected':eligible.get(target),'target_actual':observed.get(target),
                   'missing':missing,'wrong':wrong,'extra':extra,
                   'query_progress':status,'pass':finished,
                   'interpretation':'Diagnostic of dense event-time progression only. No live watermark or restart guarantee.'})
    save(output,report)
    result={'pass':finished,'source_seen':len(raw),
            'eligible_closed_windows':len(eligible),'observed_final_windows':len(observed),
            'target_expected':eligible.get(target),'target_actual':observed.get(target),
            'missing':len(missing),'wrong':len(wrong),'extra':len(extra),
            'tasks':status.get('tasks'),'query_errors':status.get('query_errors')}
    print('DENSE_RESULT',json.dumps(result,ensure_ascii=False),flush=True)
    print('REPORT',output,flush=True)
    return finished


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    modes=parser.add_mutually_exclusive_group()
    modes.add_argument('--execute',action='store_true')
    modes.add_argument('--check',metavar='REPORT_JSON')
    parser.add_argument('--bootstrap',default='localhost:9092')
    parser.add_argument('--ksql-url',default='http://localhost:8088')
    parser.add_argument('--pause',type=float,default=0.5,help='Wall-clock pause between events (default 0.5s)')
    parser.add_argument('--read-timeout',type=float,default=12)
    parser.add_argument('--max-wait',type=float,default=50)
    args=parser.parse_args()
    if not (0 <= args.pause <= 10 and 1<=args.max_wait<=300 and args.read_timeout>=1):
        parser.error('Invalid time values')
    if not args.execute and not args.check:
        print('PLAN ONLY: 1 new source topic + 1 source stream + 1 minimal EMIT FINAL query,')
        print('25 records at successive 5-second event-time intervals (0,5,...120s).')
        print('No changes to previous P0 objects. No clean-up is automatic.')
        print(final_sql('P0_EF_DENSE_PREVIEW_SRC','P0_EF_DENSE_PREVIEW_FINAL','p0_ef_dense_preview_final'))
        print('Run --execute only once. Use --check REPORT_JSON to re-read.')
        return 0
    if args.check:
        dest=Path(args.check)
        report=json.loads(dest.read_text())
        return 0 if check(args, report, dest) else 2

    token=uuid.uuid4().hex[:8]
    stream=f'P0_EF_DENSE_{token.upper()}_SRC'
    table=f'P0_EF_DENSE_{token.upper()}_FINAL'
    source=f'p0_ef_dense_{token}_raw'
    output=f'p0_ef_dense_{token}_final'
    run_id=f'p0_ef_dense_{token}'
    user_id=f'p0_ef_dense_user_{token}'
    base=(time.time_ns()//1_000_000//STEP_MS)*STEP_MS
    dest=Path('runs')/f'p0_emit_final_dense_{token}.json'
    report={'run_id':run_id,'user_id':user_id,'base_ms':base,
            'source_stream':stream,'source_topic':source,
            'output_table':table,'output_topic':output,
            'sql_stream':stream_sql(stream,source),'sql_final':final_sql(stream,table,output),
            'safety':'ONE NEW SOURCE AND ONE NEW FINAL QUERY; NO EXISTING OBJECTS MODIFIED OR DROPPED'}
    save(dest,report)
    post_ksql(args.ksql_url,report['sql_stream'])
    print('CREATED_SOURCE',stream,source,flush=True)
    settings=("SET 'auto.offset.reset'='earliest';\n"
              "SET 'cache.max.bytes.buffering'='0';\n"
              "SET 'ksql.streams.commit.interval.ms'='50';\n")
    res=post_ksql(args.ksql_url,settings+report['sql_final'])
    qids=[x.get('commandStatus',{}).get('queryId') for x in res if x.get('commandStatus',{}).get('queryId')]
    if len(qids)!=1:
        print('CREATE_RESPONSE',res)
        raise RuntimeError('Expected one query ID; no events have been sent.')
    report['query_id']=qids[0]
    save(dest,report)
    print('CREATED_FINAL',report['query_id'],output,flush=True)
    deadline=time.monotonic()+45
    while time.monotonic()<deadline and not is_running(args.ksql_url,report['query_id']):
        time.sleep(1)
    if not is_running(args.ksql_url,report['query_id']):
        raise RuntimeError('FINAL query not RUNNING; no source records sent. Check report.')
    time.sleep(2)
    prod=Producer({'bootstrap.servers':args.bootstrap,'acks':'all'})
    errors=[]
    for evt in events(run_id,user_id,base):
        prod.produce(source,key=user_id.encode(),value=json.dumps(evt,separators=(',',':')).encode(),
                     callback=lambda err,msg: errors.append(str(err)) if err else None)
        prod.poll(0)
        if args.pause: time.sleep(args.pause)
    left=prod.flush(30)
    if left or errors:
        raise RuntimeError(f'Kafka delivery error: remaining={left}, errors={errors}')
    print('DELIVERED 25 records steps 0..24 with event times +0..+120 seconds',flush=True)
    # Do not introduce synthetic control events that change stream time beyond +120.
    start=time.monotonic()
    while True:
        if check(args,report,dest):
            break
        if time.monotonic()-start>=args.max_wait:
            break
        time.sleep(3)
    return 0 if report.get('pass') else 2

if __name__=='__main__':
    raise SystemExit(main())
