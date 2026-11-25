#!/usr/bin/env python3
"""P0-T01 minimal EMIT FINAL replay diagnostic.

Uses EXISTING registered source P0_EF_61F60DAF_SRC and its unchanged five
Kafka records. --execute creates exactly ONE uniquely named isolated CTAS
query/output topic, and sends ZERO Kafka source records. Does not drop or
restart any query/container. No commits of Kafka consumer offsets.

A query is created only with --execute; --check reads an existing result JSON
and output topic without deploying again.

Requires previous experiments/p0_closed_run_audit.py and
experiments/p0_isolated_grace_sweep.py, plus confluent_kafka.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import Consumer

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'experiments'))
from p0_closed_run_audit import read_snapshot, parse_message, extract_changes, expected_windows
from p0_isolated_grace_sweep import post_ksql, is_running

SOURCE = 'P0_EF_61F60DAF_SRC'
RAW = 'p0_ef_61f60daf_raw'
RUN_ID = 'p0_emit_final_61f60daf'
USER_ID = 'p0_emit_final_user_61f60daf'
BASE_MS = 1795609190000
EXPECTED_STEPS = [0, 2, 4, 8, 20]


def sql_for(table, topic):
    return f'''CREATE TABLE {table}
WITH (KAFKA_TOPIC='{topic}', VALUE_FORMAT='JSON', KEY_FORMAT='JSON',
      PARTITIONS=1, REPLICAS=1) AS
SELECT RUN_ID RUN_ID,
       USER_ID USER_ID,
       WINDOWSTART WINDOW_START_MS,
       WINDOWEND WINDOW_END_MS,
       COUNT(*) EVENT_COUNT
FROM {SOURCE}
WINDOW HOPPING (SIZE 25 SECONDS, ADVANCE BY 5 SECONDS,
                GRACE PERIOD 5 SECONDS)
GROUP BY RUN_ID, USER_ID
EMIT FINAL;'''


def read_source(bootstrap, timeout):
    c = Consumer({'bootstrap.servers':bootstrap,
                  'group.id':'p0_ef_min_source_'+uuid.uuid4().hex[:10],
                  'enable.auto.commit':False})
    try:
        msgs, lows, highs = read_snapshot(c, RAW, timeout)
    finally:
        c.close()
    if lows != {0: 0} or highs != {0: 5} or len(msgs) != 5:
        raise RuntimeError(f'Refusing: existing source changed: low={lows} high={highs} records={len(msgs)}')
    raw = []
    for partition, offset, key, value in msgs:
        evt = parse_message(key, value, is_ksql=False)
        if evt['run_id'] != RUN_ID or evt['user_id'] != USER_ID:
            raise RuntimeError(f'Refusing: unexpected run or user in source offset={offset}')
        raw.append((partition, offset, evt))
    steps=[r[2]['logical_step'] for r in raw]
    timestamps=[int(r[2]['timestamp']) for r in raw]
    if steps != EXPECTED_STEPS or timestamps != [BASE_MS+s*5000 for s in EXPECTED_STEPS]:
        raise RuntimeError(f'Refusing: unexpected source steps/timestamps: {steps}, {timestamps}')
    return raw


def read_output(bootstrap, topic, timeout):
    c=Consumer({'bootstrap.servers':bootstrap,
                'group.id':'p0_ef_min_output_'+uuid.uuid4().hex[:10],
                'enable.auto.commit':False})
    try:
        msgs, lows, highs=read_snapshot(c,topic,timeout)
    finally:
        c.close()
    updates, latest=extract_changes(msgs,RUN_ID)
    output={k:int(v['event_count']) for k,v in latest.items()}
    return {'topic_high_offsets':{str(k):v for k,v in highs.items()},
            'records':len(msgs), 'updates':len(updates), 'latest':output}


def query_progress(url, query_id):
    resp=post_ksql(url, f'EXPLAIN {query_id};')
    q=resp[0]['queryDescription']
    tasks=[]
    for t in q.get('tasksMetadata',[]):
        for x in t.get('topicOffsets',[]):
            p=x.get('topicPartitionEntity',{})
            tasks.append({'task_id':t.get('taskId'), 'topic':p.get('topic'),
                          'partition':p.get('partition'),
                          'end_offset':x.get('endOffset'),
                          'committed_offset':x.get('committedOffset')})
    return {'state':q.get('state'), 'errors':q.get('queryErrors'),
            'tasks':tasks, 'topology':q.get('topology')}


def save(path, report):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report,indent=2,ensure_ascii=False,default=str)+'\n')


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--execute',action='store_true',help='Create one new minimal FINAL query (no source writes).')
    ap.add_argument('--check',default=None,help='Read an existing report/output topic without creating anything.')
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--ksql-url',default='http://localhost:8088')
    ap.add_argument('--timeout-sec',type=float,default=30)
    args=ap.parse_args()
    if args.execute and args.check:
        ap.error('Use --execute or --check, not both')
    if not args.execute and not args.check:
        print('PLAN ONLY: one new minimal COUNT(*)/EMIT FINAL query over existing five raw records.\n')
        print(sql_for('P0_EF_MIN_F5_PREVIEW','p0_ef_min_f5_preview'))
        print('\nRun --execute to create a query and write a result report.')
        return 0

    raw=read_source(args.bootstrap, 20)
    expected=expected_windows(raw)
    stream_time=max(int(evt['timestamp']) for _,_,evt in raw)
    # Kafka Streams closes a window only after stream time exceeds its close boundary.
    eligible={k:int(v['event_count']) for k,v in expected.items()
              if int(k[3])+5000 < stream_time}
    target_key=(RUN_ID,USER_ID,BASE_MS,BASE_MS+25000)
    assert eligible[target_key]==3
    if args.check:
        dest=Path(args.check)
        report=json.loads(dest.read_text())
        topic=report['topic']
        query_id=report['query_id']
        print('CHECK ONLY: no new query or Kafka event created.')
    else:
        token=uuid.uuid4().hex[:8]
        table='P0_EF_MIN_F5_'+token.upper()
        topic='p0_ef_min_f5_'+token
        dest=Path('runs')/f'p0_emit_final_minimal_replay_{token}.json'
        report={'source':SOURCE,'source_topic':RAW,'run_id':RUN_ID,
                'table':table,'topic':topic,'sql':sql_for(table,topic),
                'source_raw_records':len(raw),'eligible_window_count':len(eligible),
                'expected_target_count':3,'produced_source_events':0}
        save(dest,report)  # Preserve query name even if server request fails.
        settings=("SET 'auto.offset.reset'='earliest';\n"
                  "SET 'cache.max.bytes.buffering'='0';\n"
                  "SET 'ksql.streams.commit.interval.ms'='50';\n")
        result=post_ksql(args.ksql_url,settings+report['sql'])
        ids=[x.get('commandStatus',{}).get('queryId') for x in result
             if x.get('commandStatus',{}).get('queryId')]
        if len(ids)!=1:
            print('CREATE RESPONSE:',json.dumps(result,indent=2))
            raise RuntimeError('Query ID not found; check ksqlDB server before retrying.')
        query_id=ids[0]
        report['query_id']=query_id
        save(dest,report)
        print('CREATED:',query_id,'topic:',topic,flush=True)
        deadline=time.monotonic()+25
        while time.monotonic()<deadline:
            if is_running(args.ksql_url,query_id):
                break
            time.sleep(1)
        else:
            raise RuntimeError('Query not RUNNING; report contains name and ID.')

    deadline=time.monotonic()+args.timeout_sec
    out=None
    while time.monotonic()<deadline:
        out=read_output(args.bootstrap,topic,12)
        found=out['latest']
        if len(found)>=len(eligible):
            break
        time.sleep(2)
    found=out['latest']
    missing=[{'key':k,'expected_count':v} for k,v in eligible.items() if k not in found]
    wrong=[{'key':k,'expected_count':v,'actual_count':found[k]}
           for k,v in eligible.items() if k in found and found[k]!=v]
    extra=[{'key':k,'count':v} for k,v in found.items() if k not in eligible]
    try:
        progress=query_progress(args.ksql_url,query_id)
    except Exception as exc:
        progress={'error':repr(exc)}
    report.update({'expected_eligible_windows':len(eligible),
                   'observed_final_windows':len(found),
                   'observed_output_records':out['records'],
                   'output_topic_high_offsets':out['topic_high_offsets'],
                   'target_found':target_key in found,
                   'target_count':found.get(target_key),
                   'missing':missing,'wrong':wrong,'extra':extra,
                   'query_progress':progress})
    # Convert tuple keys to text only in final small summary; report default=str handles them.
    passed=not (missing or wrong or extra) and len(found)==len(eligible)
    report['pass']=passed
    save(dest,report)
    print('RESULT:',json.dumps({'pass':passed,'expected_final_windows':len(eligible),
                                 'observed_final_windows':len(found),
                                 'target_found':report['target_found'],
                                 'target_count':report['target_count'],
                                 'missing':len(missing),'wrong':len(wrong),'extra':len(extra),
                                 'query_tasks':progress.get('tasks')},ensure_ascii=False),flush=True)
    print('REPORT:',dest,flush=True)
    print('No source events sent. One query created only if --execute was supplied.',flush=True)
    return 0 if passed else 2


if __name__=='__main__':
    raise SystemExit(main())
