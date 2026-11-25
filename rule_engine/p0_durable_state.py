"""JSON-only SQLite checkpoint adapter for P0 *isolated* rule-engine pilot.

This is an at-least-once experimental checkpoint, not an exactly-once Kafka
transaction.  Crash between Kafka delivery and SQLite checkpoint can republish
the same deterministic semantic_event_id; readers MUST deduplicate by that ID.
Do not connect to production topics without a separate design review.
"""
from __future__ import annotations

import json
import sqlite3
from collections import Counter, deque
from dataclasses import asdict
from pathlib import Path

from state_store import StateStore
from window_finalizer import WindowFinalizer, WindowSnapshot

SCHEMA_VERSION = 1


def pack(pipeline, offsets: dict[str, int], identity: dict) -> dict:
    """Serialize the complete relevant in-memory P0 pilot state."""
    f = pipeline.finalizer
    return {
        'schema_version': SCHEMA_VERSION,
        'identity': identity,
        'offsets': dict(offsets),
        'pipeline': {
            'finalizer': {
                'grace_ms': f.grace_ms,
                'holdback_ms': f.holdback_ms,
                'min_event_count': f.min_event_count,
                'pending': [
                    {'key': list(k), 'event': snap.event,
                     'last_received_ms': snap.last_received_ms,
                     'max_event_count': snap.max_event_count,
                     'latest_event_ts_ms': snap.latest_event_ts_ms}
                    for k, snap in f.pending.items()
                ],
                'watermarks': [{'group': list(k), 'ts': int(v)}
                               for k, v in f.watermarks.items()],
                'finalized': [list(k) for k in f.finalized],
                'stats': f.stats,
            },
            'last_start': [{'group': list(k), 'ts': int(v)}
                           for k, v in pipeline.last_start.items()],
            'histories': [
                {'group': list(group), 'user_id': group[1],
                 'records': list(state.history.get(group[1], [])),
                 'last_selected_state': [
                     {'key': list(k), 'val': list(v)}
                     for k, v in state.last_selected_state.items()
                 ],
                 'last_selected_time': [
                     {'key': list(k), 'val': float(v)}
                     for k, v in state.last_selected_time.items()
                 ]}
                for group, state in pipeline.states.items()
            ],
            'metrics': dict(pipeline.metrics),
            'emitted_ids': sorted(pipeline.emitted_ids),
            'last_results': list(pipeline.last_results),
        },
    }


def unpack(data: dict, pipeline):
    if data.get('schema_version') != SCHEMA_VERSION:
        raise RuntimeError('Unsupported P0 checkpoint schema')
    d = data['pipeline']
    f = d['finalizer']
    params = (int(f['grace_ms']), int(f['holdback_ms']), int(f['min_event_count']))
    actual = (pipeline.finalizer.grace_ms, pipeline.finalizer.holdback_ms,
              pipeline.finalizer.min_event_count)
    if params != actual:
        raise RuntimeError(f'Checkpoint finalizer settings mismatch: saved={params} current={actual}')
    fz = pipeline.finalizer
    fz.pending = {}
    for rec in f['pending']:
        k = tuple(rec['key'])
        fz.pending[k] = WindowSnapshot(
            event=rec['event'],
            last_received_ms=int(rec['last_received_ms']),
            max_event_count=int(rec['max_event_count']),
            latest_event_ts_ms=int(rec['latest_event_ts_ms']))
    fz.watermarks = {tuple(v['group']): int(v['ts']) for v in f['watermarks']}
    fz.finalized = {tuple(v) for v in f['finalized']}
    fz.stats = {k:int(v) for k,v in f['stats'].items()}

    pipeline.last_start = {tuple(v['group']):int(v['ts']) for v in d['last_start']}
    pipeline.states = {}
    for record in d['histories']:
        group = tuple(record['group'])
        st = StateStore(pipeline.config)
        user = record['user_id']
        st.history[user] = deque(record['records'], maxlen=st.history_window_size)
        st.last_selected_state = {
            tuple(v['key']): tuple(v['val']) for v in record.get('last_selected_state', [])
        }
        st.last_selected_time = {
            tuple(v['key']): float(v['val']) for v in record.get('last_selected_time', [])
        }
        pipeline.states[group] = st
    pipeline.metrics = Counter(d['metrics'])
    pipeline.emitted_ids = set(d['emitted_ids'])
    pipeline.last_results = list(d['last_results'])
    return {k:int(v) for k,v in data['offsets'].items()}


class CheckpointDB:
    def __init__(self, path: str):
        self.path = str(Path(path))
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.path)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('CREATE TABLE IF NOT EXISTS checkpoint (id INTEGER PRIMARY KEY CHECK (id=1), payload TEXT NOT NULL)')
        self.db.commit()

    def read(self):
        row = self.db.execute('SELECT payload FROM checkpoint WHERE id=1').fetchone()
        return json.loads(row[0]) if row else None

    def save(self, data: dict):
        raw = json.dumps(data, sort_keys=True, separators=(',', ':'), allow_nan=False)
        with self.db:
            self.db.execute('INSERT INTO checkpoint (id,payload) VALUES (1, ?) '
                            'ON CONFLICT(id) DO UPDATE SET payload=excluded.payload', (raw,))

    def close(self):
        self.db.close()
