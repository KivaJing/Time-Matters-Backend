#!/usr/bin/env python3
"""Pure-Python sanity tests for isolated probe input/parser; no Kafka used."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'experiments'))
from p0_live_pipeline_probe import lower_keys, parse_ksql_key, parse_changelog, make_raw


def main():
    example_key = b'{"RUN_ID":"case1","USER_ID":"u1","WINDOW_START_MS":0,"WINDOW_END_MS":25000}\x00garbage'
    row = {'EVENT_COUNT': 3, 'CRAVING_AVG': 23 / 3, 'STRESS_AVG': 23 / 3,
           'MOTIVATION_AVG': 3, 'SELF_EFFICACY_AVG': 3,
           'LAST_EVENT_TS_MS': 20000, 'LATEST_RECEPTIVITY': 1}
    parsed = parse_changelog(example_key, json.dumps(row).encode())
    assert parsed['run_id'] == 'case1'
    assert parsed['event_count'] == 3
    assert parsed['window_end_ms'] == 25000
    assert parse_changelog(example_key, None) is None
    assert parse_ksql_key(b'') == {}
    raw = make_raw('case1', 'u1', 2, 12345)
    assert raw['craving'] == 9 and raw['stress'] == 9
    assert raw['motivation'] == 2 and raw['self_efficacy'] == 2
    assert raw['timestamp'] == raw['sent_at_ms'] == 12345
    assert set(lower_keys({'EVENT_COUNT':3})) == {'event_count'}
    print('PASS: isolated probe parser, deterministic inputs and safety guard data')

if __name__ == '__main__':
    main()
