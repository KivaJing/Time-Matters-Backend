#!/usr/bin/env python3
"""Isolated ksqlDB EMIT CHANGES grace-period sweep.

Each invocation/case uses a brand-new one-partition raw Kafka topic, new ksqlDB
stream and separate per-grace CTAS table/topic. Never drops or modifies existing
objects. All 4 CTAS queries are installed before the first raw message is sent.

Reports closed-run archive rule conformance, NOT live watermark correctness or
runtime intervention latency. Results may require investigation if outputs don't
stabilize before timeout. Requires previous P0-T01 scripts in experiments/ and
p0_guarded_eventtime.py in rule_engine/.
"""
from __future__ import annotations
import argparse
import json
import sys
import time
import uuid
from pathlib import Path
from urllib import request, error
from confluent_kafka import Consumer, Producer

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'experiments'))
sys.path.insert(0, str(ROOT / 'rule_engine'))
from p0_closed_run_audit import read_snapshot, expected_windows, extract_changes, parse_message, compare_windows
from p0_kafka_disorder_compare import raw_event, case_order, rule_sets_from_oracle, rule_sets_from_observed_latest, metrics

STEPS = 24
SIZE_MS = 25000
ADVANCE_MS = 5000

DDL_STREAM = '''CREATE STREAM {stream} (
 event_id STRING, run_id STRING, user_id STRING, timestamp BIGINT,
 event_type STRING, logical_step INT, logical_minutes_per_step DOUBLE,
 craving INT, stress INT, motivation INT, self_efficacy INT,
 strategy_use INT, receptivity INT, is_moving INT, in_meeting INT,
 location_type STRING, scenario STRING, sent_at_ms BIGINT
) WITH (KAFKA_TOPIC='{topic}', VALUE_FORMAT='JSON', TIMESTAMP='timestamp', PARTITIONS=1);'''

DDL_TABLE = '''CREATE TABLE {table}
 WITH (KAFKA_TOPIC='{topic}', VALUE_FORMAT='JSON', KEY_FORMAT='JSON') AS
 SELECT run_id, user_id,
 WINDOWSTART AS window_start_ms, WINDOWEND AS window_end_ms,
 COUNT(*) AS event_count,
 AVG(CAST(craving AS DOUBLE)) AS craving_avg,
 AVG(CAST(stress AS DOUBLE)) AS stress_avg,
 AVG(CAST(motivation AS DOUBLE)) AS motivation_avg,
 AVG(CAST(self_efficacy AS DOUBLE)) AS self_efficacy_avg,
 MIN(motivation) AS motivation_min,
 MIN(self_efficacy) AS self_efficacy_min,
 MAX(craving) AS craving_max, MAX(stress) AS stress_max,
 LATEST_BY_OFFSET(strategy_use) AS latest_strategy_use,
 LATEST_BY_OFFSET(receptivity) AS latest_receptivity,
 LATEST_BY_OFFSET(is_moving) AS latest_is_moving,
 LATEST_BY_OFFSET(in_meeting) AS latest_in_meeting,
 LATEST_BY_OFFSET(location_type) AS latest_location_type,
 LATEST_BY_OFFSET(scenario) AS latest_scenario,
 MAX(sent_at_ms) AS last_sent_at_ms,
 MAX(timestamp) AS last_event_ts_ms,
 UNIX_TIMESTAMP() AS ksql_emit_ts_ms,
 (UNIX_TIMESTAMP() - MAX(sent_at_ms)) AS ksql_latency_ms
 FROM {stream}
 WINDOW HOPPING (SIZE 25 SECONDS, ADVANCE BY 5 SECONDS, GRACE PERIOD {grace} SECONDS)
 GROUP BY run_id, user_id
 HAVING COUNT(*) >= 1
 EMIT CHANGES;'''


def post_ksql(url, sql):
    payload = json.dumps({'ksql':sql, 'streamsProperties':{}}).encode('utf-8')
    req = request.Request(url.rstrip('/')+'/ksql', data=payload, headers={'Content-Type':'application/vnd.ksql.v1+json; charset=utf-8'})
    try:
        with request.urlopen(req, timeout=45) as resp:
            data=json.load(resp)
    except error.HTTPError as exc:
        raise RuntimeError(f'ksqlDB HTTP {exc.code}: {exc.read().decode(errors="replace")}') from exc
    for entry in data:
        status=entry.get('commandStatus',{})
        if status and status.get('status') not in ('SUCCESS','QUEUED'):
            raise RuntimeError(f'ksqlDB returned non-success status: {entry}')
        if entry.get('@type') in ('error', 'error_message'):
            raise RuntimeError(f'ksqlDB returned error: {entry}')
    return data


def is_running(url, query_id):
    data=post_ksql(url,'SHOW QUERIES;')
    queries=[q for block in data for q in block.get('queries', [])]
    return any(q.get('id')==query_id and q.get('state')=='RUNNING' for q in queries)


def provision(args, case, uid, graces):
    stream=f'P0_GS_{uid}_{case.upper()}'
    src=f'p0_gs_{uid}_{case}_raw'
    # Important: create all queries BEFORE publishing any raw input.
    resp=post_ksql(args.ksql_url, DDL_STREAM.format(stream=stream,topic=src))
    print('CREATED SOURCE', stream, src, flush=True)
    objects=[]
    for grace in graces:
        table=f'P0_GS_{uid}_{case.upper()}_{grace}'
        topic=f'p0_gs_{uid}_{case}_g{grace}'
        sql=DDL_TABLE.format(table=table,topic=topic,stream=stream,grace=grace)
        settings=("SET 'auto.offset.reset'='earliest';\n"
                  "SET 'cache.max.bytes.buffering'='0';\n"
                  "SET 'ksql.streams.commit.interval.ms'='50';\n")
        resp=post_ksql(args.ksql_url, settings + sql)
        qids=[e.get('commandStatus',{}).get('queryId') for e in resp if e.get('commandStatus',{}).get('queryId')]
        if len(qids)!=1:
            raise RuntimeError(f'No unique queryId for {table}: {resp}')
        objects.append({'grace_sec':grace,'table':table,'topic':topic,'query_id':qids[0]})
        print('CREATED QUERY', grace, qids[0], topic,flush=True)
    deadline=time.monotonic()+45
    while time.monotonic() < deadline:
        if all(is_running(args.ksql_url, q['query_id']) for q in objects):
            break
        time.sleep(1)
    else:
        raise TimeoutError('Some CTAS queries not RUNNING; no events sent.')
    # All persistent queries have been registered. Allow source consumer registration.
    time.sleep(2)
    return {'stream':stream,'raw_topic':src,'queries':objects}


def deliver(args, case, run_id, user, base, raw_topic):
    producer=Producer({'bootstrap.servers':args.bootstrap,'acks':'all'})
    errors=[]
    def callback(err, msg):
        if err: errors.append(str(err))
    for i in case_order(case):
        evt=raw_event(run_id,user,base,i)
        producer.produce(raw_topic,key=user.encode(), value=json.dumps(evt,separators=(',',':')).encode(),callback=callback)
        producer.poll(0)
        if args.pause:
            time.sleep(args.pause)
    left=producer.flush(30)
    if left or errors: raise RuntimeError(f'Kafka produce failed: left={left}; errors={errors}')
    print('DELIVERED',case,'raw_topic=',raw_topic,'events=',STEPS,flush=True)


def snapshot(c, topic, timeout):
    records, _, highs=read_snapshot(c,topic,timeout)
    return records,highs


def assess(args, info, cfg):
    c=Consumer({'bootstrap.servers':args.bootstrap,
                'group.id':'p0_grace_sweep_reader_'+uuid.uuid4().hex[:12],
                'enable.auto.commit':False,'auto.offset.reset':'earliest'})
    try:
        source,src_high=snapshot(c,info['raw_topic'],args.read_timeout)
        raw=[]
        for p,o,key,value in source:
            obj=parse_message(key,value,is_ksql=False)
            if obj and str(obj.get('run_id'))==info['run_id']:
                raw.append((p,o,obj))
        if len(raw)!=STEPS:
            raise RuntimeError(f'Raw snapshot incomplete: found {len(raw)} expected {STEPS}')
        expected=expected_windows(raw,SIZE_MS,ADVANCE_MS)
        oracle,_=rule_sets_from_oracle(expected,cfg)
        reports=[]
        for q in info['queries']:
            topic_records, highs=snapshot(c,q['topic'],args.read_timeout)
            updates, latest=extract_changes(topic_records,info['run_id'])
            mismatches=compare_windows(expected,latest)
            predicted,_=rule_sets_from_observed_latest(latest,cfg)
            scores={r:metrics(oracle[r],predicted[r]) for r in ('R2','R3')}
            reports.append({**q,'source_archive_match':not mismatches,
                            'raw_events':len(raw),'expected_windows':len(expected),
                            'changelog_updates':len(updates),'observed_windows':len(latest),
                            'mismatch_count':len(mismatches),'mismatch_examples':mismatches[:10],
                            'rule_conformance':scores,
                            'topic_end_offsets':highs})
        return reports, src_high
    finally:
        c.close()


def run(args):
    cfg=json.loads((ROOT/'rule_engine'/'config.json').read_text())
    uid=uuid.uuid4().hex[:7]
    out=Path(args.output)
    out.parent.mkdir(exist_ok=True,parents=True)
    all_cases=[]
    for case in args.cases:
        run_id=f'p0_grace_{case}_{uid}'
        user=f'p0_grace_user_{uid}'
        base=(time.time_ns()//1_000_000//ADVANCE_MS)*ADVANCE_MS
        entry={'case':case,'run_id':run_id,'user_id':user,
               'base_time_ms':base,'graces':args.graces,'safety':'ALL NEW TOPICS; NO DROP TABLE; NO PROD WRITES'}
        # Save manifest BEFORE any data is sent, so failed cases can be audited.
        all_cases.append(entry)
        try:
            entry.update(provision(args,case,uid,args.graces))
            out.write_text(json.dumps(all_cases,indent=2)+'\n')
            deliver(args,case,run_id,user,base,entry['raw_topic'])
            start=time.monotonic()
            prev=None
            stable_from=None
            last=None
            while time.monotonic()-start < args.max_wait:
                time.sleep(args.check_interval)
                reports, offsets=assess(args,entry,cfg)
                fingerprint=tuple((r['changelog_updates'],r['observed_windows']) for r in reports)
                if fingerprint==prev:
                    if stable_from is None: stable_from=time.monotonic()
                else:
                    stable_from=None
                prev=fingerprint
                last=(reports,offsets)
                if all(r['changelog_updates']>0 for r in reports) and stable_from is not None and time.monotonic()-stable_from >= args.quiet_sec:
                    break
            reports,offsets=last if last else assess(args,entry,cfg)
            entry['results']=reports
            entry['source_end_offsets']=offsets
            entry['observed_quiet_sec']=args.quiet_sec if stable_from and time.monotonic()-stable_from >= args.quiet_sec else None
            if entry['observed_quiet_sec'] is None:
                entry['warning']='Not all queries reached observed quiet period; inspect results before using.'
            print('CASE',case,run_id,flush=True)
            for r in reports:
                r2=r['rule_conformance']['R2']
                r3=r['rule_conformance']['R3']
                print('GRACE_RESULT',json.dumps({
                    'case':case,'grace_sec':r['grace_sec'],
                    'complete':r['source_archive_match'],
                    'mismatches':r['mismatch_count'],
                    'windows':r['observed_windows'],
                    'R2_recall':r2['recall'],'R2_f1':r2['f1'],
                    'R3_recall':r3['recall'],'R3_f1':r3['f1'],
                }),flush=True)
        except Exception as exc:
            entry['error']=repr(exc)
            print('ERROR',case,repr(exc),flush=True)
            out.write_text(json.dumps(all_cases,indent=2)+'\n')
            raise
        finally:
            out.write_text(json.dumps(all_cases,indent=2)+'\n')
    print('SAVED:',out,flush=True)
    print('IMPORTANT: Archive-only conformance; not live watermark, clinical validity, or latency proof.')
    print('No Kafka topics or ksqlDB objects were deleted. Manifest lists isolated objects.')


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--cases',nargs='+',default=['beyond_grace'],choices=['ordered','adjacent','beyond_grace'])
    ap.add_argument('--graces',nargs='+',type=int,default=[5,30,60,120])
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--ksql-url',default='http://localhost:8088')
    ap.add_argument('--pause',type=float,default=0.12)
    ap.add_argument('--read-timeout',type=int,default=20)
    ap.add_argument('--check-interval',type=float,default=4.0)
    ap.add_argument('--quiet-sec',type=float,default=8.0)
    ap.add_argument('--max-wait',type=float,default=80.0)
    ap.add_argument('--output',default='runs/p0_isolated_grace_sweep.json')
    args=ap.parse_args()
    if any(g<0 or g>3600 for g in args.graces) or len(set(args.graces))!=len(args.graces):
        ap.error('Grace values must be unique nonnegative integers <= 3600')
    if args.max_wait<=0 or args.pause<0:
        ap.error('Invalid wait/pause')
    run(args)

if __name__=='__main__': main()
