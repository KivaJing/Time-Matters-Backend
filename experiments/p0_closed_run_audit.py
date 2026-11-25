#!/usr/bin/env python3
"""Read-only P0 closed-run audit: raw Kafka vs latest ksqlDB changelog.

The --closed-run flag is an assertion by the experimenter that the generator for
this run stopped. Re-reads source high offsets after both bounded topic scans.
Independent reconstruction detects missing/out-of-order/dropped raw contributions.
The 'fence' is valid ONLY for a completed, stable, verified experiment archive.
It is NOT a continuous runtime Kafka / ksqlDB watermark.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import hashlib
import json
import math
from pathlib import Path
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'rule_engine'))
from p0_guarded_eventtime import OrderedSemanticEngine

NUMERIC_FIELDS = ('craving', 'stress', 'motivation', 'self_efficacy')
LATEST_FIELDS = ('strategy_use', 'receptivity', 'is_moving', 'in_meeting', 'location_type', 'scenario')


def parse_message(key, value, *, is_ksql):
    if value is None:
        return None
    obj = {str(k).lower(): v for k, v in json.loads(value).items()}
    if is_ksql and key:
        # ksqlDB's JSON key can contain trailing bytes after the final brace.
        fragment = key.split(b'\x00', 1)[0]
        brace = fragment.rfind(b'}')
        if brace >= 0:
            try:
                decoded = json.loads(fragment[:brace + 1].decode('utf-8'))
                obj.update({str(k).lower(): v for k, v in decoded.items()})
            except (UnicodeError, ValueError):
                raise ValueError('Could not parse ksqlDB JSON key')
    return obj


def read_snapshot(consumer, topic, timeout_sec):
    """Read bounded Kafka snapshot using explicit offsets; no consumer commits."""
    from confluent_kafka import TopicPartition
    md = consumer.list_topics(topic, timeout=10)
    if topic not in md.topics or md.topics[topic].error:
        raise RuntimeError(f'Missing or unusable topic: {topic}')
    positions, lows, highs = {}, {}, {}
    for partition in sorted(md.topics[topic].partitions):
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=10, cached=False)
        lows[partition], highs[partition] = low, high
        if high > low:
            positions[partition] = low
    if any(low != 0 for low in lows.values()):
        raise RuntimeError(f'{topic}: topic beginning truncated; cannot certify complete run: {lows}')
    if not positions:
        return [], lows, highs
    consumer.assign([TopicPartition(topic, p, low) for p, low in positions.items()])
    records = []
    remaining = set(positions)
    deadline = time.monotonic() + timeout_sec
    while remaining and time.monotonic() < deadline:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(f'{topic}: {msg.error()}')
        p = msg.partition()
        if p not in remaining:
            continue
        if msg.offset() >= highs[p]:
            remaining.discard(p)
            continue
        if msg.offset() < positions[p]:
            raise RuntimeError(f'{topic}:{p} offset regression')
        positions[p] = msg.offset() + 1
        records.append((p, msg.offset(), msg.key(), msg.value()))
        if positions[p] >= highs[p]:
            remaining.discard(p)
    consumer.unassign()
    if remaining:
        raise TimeoutError(f'{topic}: snapshot read timed out at partitions {remaining}')
    records.sort(key=lambda x: (x[0], x[1]))
    return records, lows, highs


def expected_windows(raw, size_ms=25000, advance_ms=5000):
    """Independent hopping-window fold from the raw source snapshot."""
    groups = defaultdict(list)
    per_user_partition = defaultdict(set)
    for partition, offset, item in raw:
        run, user = str(item['run_id']), str(item['user_id'])
        per_user_partition[(run, user)].add(partition)
        ts = int(item['timestamp'])
        anchor = ts // advance_ms * advance_ms
        # Include all overlapping windows that contain the observation.
        count = math.ceil(size_ms / advance_ms)
        for n in range(count):
            start = anchor - n * advance_ms
            end = start + size_ms
            if start <= ts < end:
                groups[(run, user, start, end)].append((partition, offset, item))
    unsafe = {str(k): sorted(v) for k, v in per_user_partition.items() if len(v) != 1}
    if unsafe:
        raise ValueError(f'Same source run/user spans multiple partitions: {unsafe}')
    result = {}
    for key, items in groups.items():
        items.sort(key=lambda t: (t[0], t[1]))
        events = [x[2] for x in items]
        latest = events[-1]
        r = {'run_id': key[0], 'user_id': key[1], 'window_start_ms': key[2],
             'window_end_ms': key[3], 'event_count': len(events),
             'last_event_ts_ms': max(int(x['timestamp']) for x in events),
             'last_sent_at_ms': max(int(x['sent_at_ms']) for x in events)}
        for name in NUMERIC_FIELDS:
            vals = [float(x[name]) for x in events]
            r[name + '_avg'] = sum(vals) / len(vals)
        r.update({
            'motivation_min': min(int(x['motivation']) for x in events),
            'self_efficacy_min': min(int(x['self_efficacy']) for x in events),
            'craving_max': max(int(x['craving']) for x in events),
            'stress_max': max(int(x['stress']) for x in events),
        })
        for name in LATEST_FIELDS:
            r['latest_' + name] = latest.get(name)
        result[key] = r
    return result


def extract_changes(msgs, run_id):
    updates = []
    latest = {}
    seen_partitions = defaultdict(set)
    for partition, offset, key, value in msgs:
        item = parse_message(key, value, is_ksql=True)
        if not item or str(item.get('run_id')) != run_id:
            continue
        window_key = (str(item['run_id']), str(item['user_id']),
                      int(item['window_start_ms']), int(item['window_end_ms']))
        seen_partitions[window_key[:2]].add(partition)
        updates.append((partition, offset, item))
        latest[window_key] = item
    if any(len(parts) != 1 for parts in seen_partitions.values()):
        raise ValueError('Same run/user changelog emitted on multiple partitions: cannot assert ordering')
    return updates, latest


def compare_windows(expected, actual, atol=1e-6):
    problems = []
    missing = sorted(set(expected) - set(actual))
    extra = sorted(set(actual) - set(expected))
    for key in missing[:20]:
        problems.append({'key': list(key), 'error': 'MISSING_CHANGELOG_WINDOW'})
    for key in extra[:20]:
        problems.append({'key': list(key), 'error': 'EXTRA_CHANGELOG_WINDOW'})
    fields = ('event_count','craving_avg','stress_avg','motivation_avg',
              'self_efficacy_avg','motivation_min','self_efficacy_min',
              'craving_max','stress_max','last_event_ts_ms','last_sent_at_ms',
              'latest_strategy_use','latest_receptivity','latest_is_moving',
              'latest_in_meeting','latest_location_type','latest_scenario')
    for key in sorted(set(expected) & set(actual)):
        for field in fields:
            a, b = expected[key].get(field), actual[key].get(field)
            if isinstance(a, (int, float)) and not isinstance(a, bool) and isinstance(b, (int, float)):
                good = abs(float(a)-float(b)) <= atol
            else:
                good = a == b
            if not good:
                problems.append({'key': list(key), 'field': field,
                                 'expected': a, 'actual': b})
                if len(problems) >= 40:
                    return problems
    return problems


def audit_closed_run(raw, changes, run_id, config, *, expected_raw=None, size_ms=25000,
                     advance_ms=5000, grace_ms=5000, min_events=2):
    source = []
    events_seen = set()
    for part, off, key, value in raw:
        item = parse_message(key, value, is_ksql=False)
        if item is None or str(item.get('run_id')) != run_id:
            continue
        if not all(name in item for name in ('timestamp','run_id','user_id','event_id')):
            raise ValueError('Raw event missing identifiers/event time')
        eid = str(item['event_id'])
        if eid in events_seen:
            raise ValueError(f'Duplicate raw event_id in run: {eid}')
        events_seen.add(eid)
        source.append((part, off, item))
    if not source:
        return {'pass':False,'error':'NO_RAW_EVENTS_FOR_RUN','run_id':run_id}
    if expected_raw is not None and len(source) != expected_raw:
        return {'pass':False,'error':'WRONG_RAW_EVENT_COUNT',
                'raw_event_count':len(source),'expected_raw':expected_raw,'run_id':run_id}
    expected = expected_windows(source,size_ms,advance_ms)
    updates, latest = extract_changes(changes, run_id)
    problems = compare_windows(expected,latest)
    report = {'pass':False,'run_id':run_id,'raw_event_count':len(source),
              'expected_window_count':len(expected),'changelog_updates':len(updates),
              'latest_window_count':len(latest),'mismatch_count':len(problems),
              'mismatches':problems[:25],
              'fence_scope':'CLOSED_RUN_ARCHIVE_ONLY; not a continuous Kafka/ksqlDB watermark'}
    if problems:
        return report
    engine = OrderedSemanticEngine(config,advance_ms,grace_ms,min_events)
    for _, _, row in updates:
        outcome = engine.on_change(row)
        if outcome in ('ambiguous_equal_revision','update_after_close','older_window_after_release','new_window_beyond_fence'):
            raise ValueError(f'Cannot certify changelog: {outcome}')
    for run, user in sorted({k[:2] for k in expected}):
        end = max(k[3] for k in expected if k[:2] == (run,user))
        engine.advance_verified_watermark(run,user,end + grace_ms + 1,
                proof='EXPERIMENT-CLOSED + SNAPSHOT-HIGH-STABLE + RAW-vs-CHANGELOG-EQUALITY')
    output = engine.release(int(time.time()*1000))
    candidate_counts = Counter(rule for item in output for rule in item['all_rules'])
    dominant_counts = Counter(item['dominant_rule'] or 'NO_MATCH' for item in output)
    report.update({
        'pass':True,'min_event_count':min_events,
        'evaluated_finalized_windows':len(output),
        'filtered_window_count':engine.finalizer.stats['low_count_filtered'],
        'remaining_pending':engine.finalizer.unresolved_count(),
        'dominant_rule_counts':dict(dominant_counts),
        'candidate_rule_counts':dict(candidate_counts),
        'fence_verification':'per-user final snapshot matched independently reconstructed raw windows',
    })
    return report


def run(args):
    from confluent_kafka import Consumer, TopicPartition
    cfg = json.loads((ROOT / 'rule_engine' / 'config.json').read_text())
    c = Consumer({'bootstrap.servers':args.bootstrap,
                  'group.id':'p0_archive_reader_' + uuid.uuid4().hex,
                  'enable.auto.commit':False,
                  'auto.offset.reset':'earliest'})
    try:
        raw, raw_low, raw_high = read_snapshot(c, args.raw_topic, args.timeout_sec)
        changes, changes_low, changes_high = read_snapshot(c, args.changes_topic, args.timeout_sec)
        report = audit_closed_run(raw, changes, args.run_id, cfg,
                                  expected_raw=args.expected_raw,
                                  size_ms=args.window_size_ms,
                                  advance_ms=args.advance_ms,
                                  grace_ms=args.grace_ms,
                                  min_events=args.min_events)
        changes_in_offsets = {}
        for topic, prior_high in [(args.raw_topic,raw_high),(args.changes_topic,changes_high)]:
            for partition, old_high in prior_high.items():
                low, high = c.get_watermark_offsets(TopicPartition(topic,partition),timeout=10,cached=False)
                if high != old_high or low != 0:
                    changes_in_offsets[f'{topic}:{partition}'] = {'before':old_high,'after':high}
        report['source_offsets_initial_high'] = raw_high
        report['changes_offsets_initial_high'] = changes_high
        report['offset_instability'] = changes_in_offsets
        if changes_in_offsets:
            report['pass'] = False
            report['error'] = 'KAFKA_TOPIC_ADVANCED_DURING_AUDIT'
        # Source message order per partition and snapshot bounds are part of archived provenance.
        out_path = Path(args.report)
        out_path.parent.mkdir(parents=True,exist_ok=True)
        out_path.write_text(json.dumps(report,indent=2,ensure_ascii=False,default=str)+'\n')
        print(json.dumps(report,indent=2,ensure_ascii=False,default=str))
        print('Saved:',out_path)
        print('PASS: CLOSED-RUN SOURCE↔CHANGELOG CHECK; NOT A LIVE WATERMARK' if report['pass'] else
              'FAIL: SOURCE↔CHANGELOG AUDIT; DO NOT FINALIZE')
        return 0 if report['pass'] else 2
    finally:
        c.close()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('run_id',help='Completed P0 test run ID; generator must be stopped')
    p.add_argument('--closed-run',action='store_true',required=True,
                   help='Human assertion: no more source records will be written for this run')
    p.add_argument('--bootstrap',default='localhost:9092')
    p.add_argument('--raw-topic',default='raw_state_events_p0')
    p.add_argument('--changes-topic',default='risk_windows_p0_changes_min1')
    p.add_argument('--expected-raw',type=int)
    p.add_argument('--window-size-ms',type=int,default=25000)
    p.add_argument('--advance-ms',type=int,default=5000)
    p.add_argument('--grace-ms',type=int,default=5000)
    p.add_argument('--min-events',type=int,default=2)
    p.add_argument('--timeout-sec',type=int,default=60)
    p.add_argument('--report')
    args=p.parse_args()
    if not args.report:
        args.report=f'runs/p0_closed_run_audit_{args.run_id}.json'
    if args.window_size_ms%args.advance_ms:
        p.error('window-size-ms must be a multiple of advance-ms for this independent oracle')
    sys.exit(run(args))

if __name__=='__main__':
    main()
