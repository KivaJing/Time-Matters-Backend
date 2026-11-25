#!/usr/bin/env python3
"""Send four deterministic records to the isolated raw_state_events_p0 topic.

Three records form an informative 25s window.  A later heartbeat record
advances Kafka stream-time so EMIT FINAL can close those windows.
"""
import argparse
import json
import os
import time
import uuid


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--bootstrap', default=os.getenv('BOOTSTRAP_SERVERS', 'localhost:9092'))
    p.add_argument('--topic', default='raw_state_events_p0')
    args = p.parse_args()
    if args.topic != 'raw_state_events_p0':
        raise SystemExit('SAFETY: this test only publishes to raw_state_events_p0')

    try:
        from confluent_kafka import Producer
    except ImportError:
        raise SystemExit('Missing confluent_kafka; use the same environment as event_generator or install confluent-kafka')

    run_id = 'p0_window_test_' + uuid.uuid4().hex[:8]
    # Align record timestamps to a hopping boundary, use a historical window
    # to avoid waiting for real time; these are synthetic event-time records.
    base = int(time.time() * 1000 // 5000 * 5000 - 90000)
    points = [
        (0, 5, 5, 5, 5),
        (10000, 9, 9, 2, 2),
        (20000, 9, 9, 2, 2),
        # 70s timestamp: closes the windows above, by advancing stream time.
        (70000, 2, 2, 8, 8),
    ]
    producer = Producer({'bootstrap.servers': args.bootstrap,
                         'acks': 'all', 'linger.ms': 0})
    for i, (dt, craving, stress, motivation, efficacy) in enumerate(points):
        ts = base + dt
        event = {
            'event_id': str(uuid.uuid4()),
            'run_id': run_id,
            'user_id': 'p0_user_1',
            'timestamp': ts,
            'event_type': 'ema_state',
            'logical_step': i,
            'logical_minutes_per_step': 5.0,
            'craving': craving,
            'stress': stress,
            'motivation': motivation,
            'self_efficacy': efficacy,
            'strategy_use': 2,
            'receptivity': 1,
            'is_moving': 0,
            'in_meeting': 0,
            'location_type': 'test',
            'scenario': 'p0_window_test',
            'sent_at_ms': ts,
        }
        producer.produce(args.topic, key=b'p0_user_1', value=json.dumps(event).encode('utf-8'))
        producer.poll(0)
    producer.flush(10)
    info = {'run_id': run_id, 'base_timestamp_ms': base, 'expected_count': 3,
            'expected_craving_avg': 23/3, 'expected_stress_avg': 23/3,
            'expected_motivation_avg': 3.0, 'expected_self_efficacy_avg': 3.0,
            'source_topic': args.topic,
            'note': 'A 25s hopping window containing offsets 0,10,20 must contain 3 events. '+'The offset-70s record advances stream time.'}
    os.makedirs('runs', exist_ok=True)
    path = f'runs/{run_id}.json'
    with open(path, 'w') as f:
        json.dump(info, f, indent=2)
    print(json.dumps(info, indent=2))
    print('Saved:', path)


if __name__ == '__main__':
    main()
