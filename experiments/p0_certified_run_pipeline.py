#!/usr/bin/env python3
"""P0-T01-10: fail-closed, ARCHIVE-ONLY certified semantic-event pilot.

Reads isolated P0 raw and CHANGES topics; recomputes windows from raw;
verifies the entire run's latest CHANGES windows; constructs deterministic
semantics using original rules.py; optionally publishes to a FIXED isolated
Kafka topic after passing the audit. An operator asserts the run is closed.

NOT a true producer-enforced run-completion marker or continuous watermark.
NOT a real-time intervention path or Kafka/SQLite exactly-once transaction.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'rule_engine'))
sys.path.insert(0, str(ROOT / 'experiments'))

from p0_closed_run_audit import (audit_closed_run, extract_changes, parse_message,
                                 read_snapshot)
from p0_guarded_eventtime import GuardedWindowFinalizer, _ConsecutiveStateStore
from rules import evaluate_rules

OUTPUT_TOPIC = 'semantic_events_p0_certified_v1'
SAFE_RAW = 'raw_state_events_p0'
SAFE_CHANGES = 'risk_windows_p0_changes_min1'
SCHEMA_VERSION = 'p0-closed-run-certified-v1'


def canonical(obj):
    return json.dumps(obj, ensure_ascii=False, allow_nan=False, sort_keys=True,
                      separators=(',', ':')).encode('utf-8')


def sha256(obj):
    return hashlib.sha256(canonical(obj)).hexdigest()


def validate_topics(raw_topic, changes_topic, output_topic=OUTPUT_TOPIC):
    if not (raw_topic == SAFE_RAW or raw_topic.startswith('p0_')):
        raise ValueError('Refusing non-P0 raw topic')
    if not (changes_topic == SAFE_CHANGES or changes_topic.startswith('p0_')):
        raise ValueError('Refusing non-P0 CHANGES topic')
    if raw_topic == changes_topic or output_topic != OUTPUT_TOPIC:
        raise ValueError('Unsafe topic configuration')


def run_scoped_hashes(raw, changes, run_id):
    """Fingerprint only target-run bytes, not unrelated runs in shared topics."""
    def rows(records, is_ksql):
        out = []
        for part, off, key, value in records:
            obj = parse_message(key, value, is_ksql=is_ksql)
            if obj and str(obj.get('run_id')) == run_id:
                out.append([int(part), int(off),
                            hashlib.sha256(key or b'').hexdigest(),
                            hashlib.sha256(value or b'').hexdigest()])
        return out
    return {'raw_sha256':sha256(rows(raw, False)),
            'changelog_sha256':sha256(rows(changes, True))}


def build_certified_events(changes, run_id, config, *, grace_ms=5000,
                           min_events=2, advance_ms=5000, certificate_id):
    """Only call AFTER audit pass and snapshot stability check."""
    updates, latest = extract_changes(changes, run_id)
    fz = GuardedWindowFinalizer(grace_ms=grace_ms,
                                min_event_count=min_events)
    for key, row in sorted(latest.items()):
        outcome = fz.ingest(row)
        if outcome != 'new':
            raise RuntimeError(f'Latest-window replay unexpected {outcome}: {key}')
    for run,user in sorted({k[:2] for k in latest}):
        end = max(k[3] for k in latest if k[:2] == (run,user))
        fz.advance_verified_watermark(run,user,end+grace_ms+1,
            proof='MANUALLY-CLOSED-ARCHIVE+STABLE-SNAPSHOT+RAW-CHANGELOG-EQUALITY')
    final_windows = fz.release(wallclock_ms=0)
    if fz.unresolved_count():
        raise RuntimeError('Unreleased windows remain after archive certification')
    states = {}
    events = []
    outcomes = []
    last_start = {}
    for row in final_windows:
        group = (str(row['run_id']),str(row['user_id']))
        start = int(row['window_start_ms'])
        if start <= last_start.get(group, -10**30):
            raise RuntimeError('Non-monotonic final window')
        last_start[group] = start
        if group not in states:
            states[group] = _ConsecutiveStateStore(config, advance_ms)
        result = evaluate_rules(row, config, states[group])
        outcomes.append({'window_start_ms':start, 'user_id':group[1],
                         'rule_id':result['rule_id'] if result else None})
        if result is None:
            continue
        signature = '|'.join([SCHEMA_VERSION,run_id,group[1],
                              str(start),str(row['window_end_ms']),result['rule_id']])
        event_id = str(uuid.uuid5(uuid.NAMESPACE_URL,signature))
        evidence_keys = ('event_count','craving_avg','stress_avg','motivation_avg',
                         'self_efficacy_avg','craving_max','stress_max',
                         'motivation_min','self_efficacy_min','latest_receptivity')
        events.append({
            'semantic_event_id':event_id,
            'run_id':run_id, 'user_id':group[1],
            'semantic_type':result['semantic_type'],
            'severity':result['severity'], 'rule_id':result['rule_id'],
            'explanation':result.get('explanation',''),
            'routing_hint':result.get('routing_hint','rule_based'),
            'fast_llm_candidate':result.get('fast_llm_candidate',False),
            'all_candidates':result.get('all_candidates',[]),
            'source_window_id':row['source_window_id'],
            'source_window_start_ms':start,
            'source_window_end_ms':int(row['window_end_ms']),
            'source_last_event_ts_ms':row.get('last_event_ts_ms'),
            'source_last_sent_at_ms':row.get('last_sent_at_ms'),
            'source_ksql_emit_ts_ms':row.get('ksql_emit_ts_ms'),
            'source_latest_scenario':row.get('latest_scenario'),
            'evidence':{field:row.get(field) for field in evidence_keys},
            'certificate_id':certificate_id,
            'certification_mode':'MANUALLY_CLOSED_RUN_ARCHIVE',
            '_p0_isolated_pilot':True,
            '_not_live_watermark':True,
        })
    return events, {'evaluated_windows':len(final_windows),
                    'filtered_low_count':fz.stats['low_count_filtered'],
                    'unresolved':fz.unresolved_count(),
                    'dominant_counts':dict(Counter(r['rule_id'] or 'NO_MATCH' for r in outcomes)),
                    'updates_in_archive':len(updates)}


def validate_audit_and_build(raw, changes, run_id, config, *, expected_raw,
                             grace_ms=5000, min_events=2, size_ms=25000,
                             advance_ms=5000):
    """Pure fail-closed gate, independent from Kafka/SQLite I/O."""
    report = audit_closed_run(raw,changes,run_id,config,
               expected_raw=expected_raw,size_ms=size_ms,
               advance_ms=advance_ms,grace_ms=grace_ms,min_events=min_events)
    if not report['pass']:
        return report, [], None
    ids = run_scoped_hashes(raw,changes,run_id)
    input_identity = {'schema':SCHEMA_VERSION,'run_id':run_id,
                      'raw_fingerprint':ids['raw_sha256'],
                      'changelog_fingerprint':ids['changelog_sha256'],
                      'config_sha256':sha256(config),
                      'min_events':min_events,'grace_ms':grace_ms,
                      'window_size_ms':size_ms,'advance_ms':advance_ms}
    certificate_id = sha256(input_identity)
    events, eval_stats = build_certified_events(
          changes,run_id,config,grace_ms=grace_ms,min_events=min_events,
          advance_ms=advance_ms,certificate_id=certificate_id)
    if eval_stats['evaluated_windows'] != report['evaluated_finalized_windows'] or \
       eval_stats['filtered_low_count'] != report['filtered_window_count']:
        raise RuntimeError('Semantic replay counts differ from certification audit')
    if sum(eval_stats['dominant_counts'].values()) != eval_stats['evaluated_windows']:
        raise RuntimeError('Certification evaluation counts inconsistent')
    report.update({'certificate_id':certificate_id,**ids,
                   'config_sha256':input_identity['config_sha256'],
                   'semantic_events_to_publish':len(events),
                   'eval_stats':eval_stats,
                   'output_topic':OUTPUT_TOPIC})
    return report,events,certificate_id


class CertifiedOutbox:
    """SQLite durable outbox. Stable event ID; at-least-once crash semantics."""
    def __init__(self, path):
        import fcntl
        path = Path(path)
        path.parent.mkdir(parents=True,exist_ok=True)
        self._lockfile = open(str(path)+'.lock','a+b')
        try:
            fcntl.flock(self._lockfile.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            self._lockfile.close()
            raise RuntimeError('Another certification publisher holds the outbox lock')
        self.db = sqlite3.connect(str(path),timeout=10)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('CREATE TABLE IF NOT EXISTS certificate ('
                        'run_id TEXT PRIMARY KEY,certificate_id TEXT NOT NULL,topic TEXT NOT NULL)')
        self.db.execute('CREATE TABLE IF NOT EXISTS outbox ('
                        'event_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, payload TEXT NOT NULL,'
                        "status TEXT NOT NULL CHECK(status IN ('PENDING','SENT')))" )
        self.db.commit()

    def prepare(self, run_id, certificate_id, events):
        if len(events) != len({e['semantic_event_id'] for e in events}):
            raise ValueError('Duplicate semantic event IDs')
        with self.db:
            row = self.db.execute('SELECT certificate_id,topic FROM certificate WHERE run_id=?',
                                  (run_id,)).fetchone()
            if row and row != (certificate_id,OUTPUT_TOPIC):
                raise RuntimeError('STOP: run was already certified with different input/config')
            if row is None:
                self.db.execute('INSERT INTO certificate VALUES (?,?,?)',
                                (run_id,certificate_id,OUTPUT_TOPIC))
            for event in events:
                event_id = event['semantic_event_id']
                payload = canonical(event).decode('utf-8')
                exists = self.db.execute('SELECT run_id,payload FROM outbox WHERE event_id=?',
                                         (event_id,)).fetchone()
                if exists and exists != (run_id,payload):
                    raise RuntimeError('STOP: stable event ID collides with different content')
                if not exists:
                    self.db.execute('INSERT INTO outbox VALUES (?,?,?,?)',
                                    (event_id,run_id,payload,'PENDING'))
            stored = self.db.execute('SELECT COUNT(*) FROM outbox WHERE run_id=?',(run_id,)).fetchone()[0]
            if stored != len(events):
                raise RuntimeError('STOP: outbox event set differs from certified set')

    def pending(self,run_id):
        return self.db.execute("SELECT event_id,payload FROM outbox WHERE run_id=? "
                               "AND status='PENDING' ORDER BY event_id",(run_id,)).fetchall()

    def mark_sent(self,event_id):
        with self.db:
            cur = self.db.execute("UPDATE outbox SET status='SENT' WHERE event_id=? "
                                  "AND status='PENDING'",(event_id,))
            if cur.rowcount != 1:
                raise RuntimeError('Outbox state changed unexpectedly')

    def counts(self,run_id):
        return dict(self.db.execute('SELECT status,COUNT(*) FROM outbox WHERE run_id=? '
                                    'GROUP BY status',(run_id,)).fetchall())

    def close(self):
        import fcntl
        self.db.close()
        fcntl.flock(self._lockfile.fileno(), fcntl.LOCK_UN)
        self._lockfile.close()


def validate_bounds(consumer, bounds):
    """Fail closed if ANY scanned topic advances, including unrelated runs."""
    from confluent_kafka import TopicPartition
    changed=[]
    for topic, (lows, highs) in bounds.items():
        for p,old_high in highs.items():
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic,int(p)),timeout=10,cached=False)
            if low != lows[p] or high != old_high:
                changed.append(f'{topic}:{p} low {lows[p]}->{low}, high {old_high}->{high}')
    if changed:
        raise RuntimeError('TOPIC ADVANCED/TRUNCATED DURING CERTIFICATION: '+', '.join(changed))


def ensure_output_topic(bootstrap):
    from confluent_kafka.admin import AdminClient,NewTopic
    admin=AdminClient({'bootstrap.servers':bootstrap})
    md=admin.list_topics(timeout=10)
    if OUTPUT_TOPIC not in md.topics:
        admin.create_topics([NewTopic(OUTPUT_TOPIC,num_partitions=3,replication_factor=1)])[OUTPUT_TOPIC].result(timeout=20)
    elif md.topics[OUTPUT_TOPIC].error:
        raise RuntimeError(f'Output topic not usable: {md.topics[OUTPUT_TOPIC].error}')


def publish_pending(bootstrap,db,run_id):
    from confluent_kafka import Producer
    producer=Producer({'bootstrap.servers':bootstrap,'acks':'all','enable.idempotence':True})
    attempts=0
    for event_id, payload in db.pending(run_id):
        row=json.loads(payload)
        errors=[]
        delivered=[]
        def on_delivery(err,msg):
            if err:
                errors.append(str(err))
            else:
                delivered.append((msg.topic(),msg.partition(),msg.offset()))
        producer.produce(OUTPUT_TOPIC,key=row['user_id'].encode(),
                         value=payload.encode(),on_delivery=on_delivery)
        remain=producer.flush(20)
        if remain or errors or not delivered:
            raise RuntimeError(f'Kafka publish not confirmed for {event_id}: {errors}, rem={remain}')
        # Crash after delivery, before mark_sent => at-least-once duplicate with SAME event_id.
        db.mark_sent(event_id)
        attempts+=1
    return attempts


def main(argv=None):
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--run-id',required=True)
    ap.add_argument('--expected-raw',required=True,type=int)
    ap.add_argument('--closed-run',required=True,action='store_true',
                    help='Operator attests producer stopped for run (not cryptographic proof)')
    ap.add_argument('--publish',action='store_true',
                    help='Explicitly create ONLY semantic_events_p0_certified_v1 and publish')
    ap.add_argument('--bootstrap',default='localhost:9092')
    ap.add_argument('--raw-topic',default=SAFE_RAW)
    ap.add_argument('--changes-topic',default=SAFE_CHANGES)
    ap.add_argument('--state-db',default='runs/p0_certified_outbox_v1.sqlite')
    ap.add_argument('--report')
    ap.add_argument('--timeout-sec',type=float,default=90)
    ap.add_argument('--grace-ms',type=int,default=5000)
    ap.add_argument('--min-events',type=int,default=2)
    args=ap.parse_args(argv)
    if not args.run_id.startswith('p0_') or args.expected_raw<1:
        ap.error('Only p0_ isolated runs, expected-raw >= 1')
    if args.grace_ms<0 or args.min_events<1:
        ap.error('Invalid window parameters')
    validate_topics(args.raw_topic,args.changes_topic)
    from confluent_kafka import Consumer
    cfg=json.loads((ROOT/'rule_engine'/'config.json').read_text())
    c=Consumer({'bootstrap.servers':args.bootstrap,
                'group.id':'p0_cert_audit_'+uuid.uuid4().hex,
                'enable.auto.commit':False,'enable.auto.offset.store':False,
                'auto.offset.reset':'earliest'})
    report_path=Path(args.report or f'runs/p0_certified_run_{args.run_id}.json')
    try:
        raw,raw_low,raw_high=read_snapshot(c,args.raw_topic,args.timeout_sec)
        changes,ch_low,ch_high=read_snapshot(c,args.changes_topic,args.timeout_sec)
        bounds={args.raw_topic:(raw_low,raw_high),args.changes_topic:(ch_low,ch_high)}
        report,events,cert_id=validate_audit_and_build(raw,changes,args.run_id,cfg,
                                      expected_raw=args.expected_raw,grace_ms=args.grace_ms,
                                      min_events=args.min_events)
        validate_bounds(c,bounds)
        report.update({'source_offsets_high':raw_high,'changes_offsets_high':ch_high,
                       'closed_run_asserted':True,'published':False,
                       'publication_mode':'NONE' if not args.publish else 'AT_LEAST_ONCE'})
        if not report['pass']:
            report['published']=False
            report['source_offsets_high']=raw_high
            report['changes_offsets_high']=ch_high
            report_path.parent.mkdir(parents=True,exist_ok=True)
            report_path.write_text(json.dumps(report,indent=2,ensure_ascii=False,sort_keys=True)+'\n')
            print('CERT_FAIL',json.dumps({'run_id':args.run_id,'mismatch_count':report.get('mismatch_count'),
                              'mismatches':report.get('mismatches',[])[:5]},ensure_ascii=False))
            print('REPORT',report_path)
            return 2
        if args.publish:
            # Verify bounds again before creating topic and publishing.
            validate_bounds(c,bounds)
            ensure_output_topic(args.bootstrap)
            db=CertifiedOutbox(args.state_db)
            try:
                db.prepare(args.run_id,cert_id,events)
                report['published_attempts']=publish_pending(args.bootstrap,db,args.run_id)
                report['outbox_counts']=db.counts(args.run_id)
                report['published']=not db.pending(args.run_id)
            finally:
                db.close()
        report_path.parent.mkdir(parents=True,exist_ok=True)
        report_path.write_text(json.dumps(report,ensure_ascii=False,indent=2,sort_keys=True)+'\n')
        print('CERT_RESULT',json.dumps({
            'run_id':args.run_id,'audit_pass':report['pass'],
            'raw':report['raw_event_count'],'windows':report['expected_window_count'],
            'evaluated':report['evaluated_finalized_windows'],
            'semantic_events':len(events),'certificate_id':cert_id,
            'published':report['published'],'published_attempts':report.get('published_attempts',0),
            'output_topic':OUTPUT_TOPIC},sort_keys=True))
        print('REPORT',report_path)
        print('LIMITATION: archive-only operator closure; at-least-once publish; no online watermark')
        return 0
    except Exception as e:
        # Fail closed: never publish after audit errors. Preserve a useful failure artifact.
        report_path.parent.mkdir(parents=True,exist_ok=True)
        summary=locals().get('report', {})
        if not isinstance(summary, dict):
            summary={}
        summary=dict(summary)
        summary.update({'run_id':args.run_id,'pass':False,'publish_requested':args.publish,
                 'error':f'{type(e).__name__}: {e}',
                 'boundary':'FAILED CERTIFICATION OR DELIVERY; inspect SQLite outbox if publishing started'})
        report_path.write_text(json.dumps(summary,indent=2)+'\n')
        print('CERT_FAIL',json.dumps(summary),file=sys.stderr)
        return 2
    finally:
        c.close()


if __name__=='__main__':
    raise SystemExit(main())
