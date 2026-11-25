#!/usr/bin/env python3
"""Continue an existing P0 EMIT FINAL probe at +100s without provisioning queries."""
import json
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

from confluent_kafka import Consumer

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'experiments'))
from p0_emit_final_probe import publish, query_state, post_ksql
from p0_closed_run_audit import read_snapshot, parse_message

report = Path('runs/p0_emit_final_probe_61f60daf.json')
assert report.exists(), f'Probe report not found: {report}'
m = json.loads(report.read_text())
assert m['source_topic'] == 'p0_ef_61f60daf_raw'
assert m['run_id'] == 'p0_emit_final_61f60daf'
assert {q['alias'] for q in m['queries']} == {'c5', 'f5', 'f60'}
args = SimpleNamespace(bootstrap='localhost:9092', ksql_url='http://localhost:8088', scan_timeout=15)

# Guard against reruns: do not send step=20 twice.
c = Consumer({'bootstrap.servers': args.bootstrap,
              'group.id': 'p0_ef_continue_' + uuid.uuid4().hex,
              'enable.auto.commit': False})
try:
    source, _, _ = read_snapshot(c, m['source_topic'], 15)
finally:
    c.close()
already_sent = any(
    (r := parse_message(key, value, is_ksql=False))
    and r.get('run_id') == m['run_id'] and int(r.get('logical_step', -1)) == 20
    for _, _, key, value in source
)
if already_sent:
    print('SKIP: step=20 already exists in isolated raw topic')
else:
    publish(args, m['source_topic'], m['run_id'], m['user_id'], m['base_time_ms'], 20)

last = None
for delay in (2, 5, 10):
    time.sleep(delay)
    state = query_state(args, m)
    last = state
    print('AFTER100', json.dumps({
        alias: {'high_offsets': q['topic_high_offsets'],
                'run_update_rows': q['run_update_rows'],
                'target_emissions': q['target_emissions'],
                'target_count': q['target_event_count']}
        for alias, q in state.items()
    }, sort_keys=True), flush=True)

queries_resp = post_ksql(args.ksql_url, 'SHOW QUERIES;')
queries = {q.get('id'): q for block in queries_resp for q in block.get('queries', [])}
for spec in m['queries']:
    print('QUERY_STATUS', spec['alias'], spec['query_id'],
          json.dumps(queries.get(spec['query_id'], {'not_found': True}), ensure_ascii=False))

out = Path('runs/p0_emit_final_after100_61f60daf.json')
out.write_text(json.dumps({'source_report': str(report), 'after100': last,
                           'query_status': {s['alias']: queries.get(s['query_id']) for s in m['queries']}},
                          indent=2, ensure_ascii=False) + '\n')
print('SAVED:', out)
