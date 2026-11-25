#!/usr/bin/env python3
"""Offline regression tests; no Kafka or other services required."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'rule_engine'))
from window_finalizer import WindowFinalizer


def event(run='run1', user='u1', start=0, end=25000, count=1,
          ts=0, craving=5.0, stress=5.0, motivation=5.0, efficacy=5.0):
    return dict(run_id=run, user_id=user, window_start_ms=start,
                window_end_ms=end, event_count=count, last_event_ts_ms=ts,
                craving_avg=craving, stress_avg=stress,
                motivation_avg=motivation, self_efficacy_avg=efficacy)


def test_update_replaces_partial():
    f = WindowFinalizer(holdback_ms=1000)
    f.ingest(event(count=1, ts=0), now_ms=0)
    f.ingest(event(count=2, ts=10000, craving=7), now_ms=100)
    f.ingest(event(count=3, ts=20000, craving=7.6666667, stress=7.6666667,
                   motivation=3, efficacy=3), now_ms=200)
    assert f.release(2000) == [], 'must not finalize before event-time close'
    f.ingest(event(start=45000, end=70000, ts=50000), now_ms=300)
    out = f.release(1400)
    assert len(out) == 1, out
    assert out[0]['event_count'] == 3
    assert abs(out[0]['craving_avg'] - 7.6666667) < 1e-5
    assert out[0]['stress_avg'] >= 7 and out[0]['motivation_avg'] <= 3
    assert f.release(2000) == []
    f.ingest(event(count=3, ts=20000), now_ms=2100)
    assert f.stats['updates_after_finalization'] == 1
    print('PASS partial → latest aggregate → exactly one finalized window')


def test_run_user_isolation():
    f = WindowFinalizer(holdback_ms=0)
    for run, user in [('r1','u'), ('r2','u'), ('r1','v')]:
        f.ingest(event(run=run,user=user,count=2,ts=20000), now_ms=0)
    f.ingest(event(run='r1',user='u',start=45000,end=70000,ts=50000),now_ms=1)
    out = f.release(2)
    assert len(out) == 1 and out[0]['run_id']=='r1' and out[0]['user_id']=='u'
    print('PASS run/user-isolated watermarks')


def test_sorted_and_low_count():
    f = WindowFinalizer(holdback_ms=0)
    # Deliberately feed overlapping windows in reverse temporal order.
    for start in [10000, 5000, 0]:
        f.ingest(event(start=start, end=start+25000, count=2, ts=start+10000), now_ms=0)
    f.ingest(event(start=45000,end=70000,count=1,ts=60000), now_ms=1)
    out = f.release(2)
    assert [e['window_start_ms'] for e in out] == [0,5000,10000]
    assert f.stats['filtered_low_count'] == 0
    # Advance past the one-event window: it must not enter rule evaluation.
    f.ingest(event(start=90000,end=115000,count=1,ts=100000),now_ms=3)
    f.release(4)
    assert f.stats['filtered_low_count'] == 1
    print('PASS ordering and min-event-count filtering')


def test_revisions_and_holdback():
    f = WindowFinalizer(holdback_ms=1000)
    f.ingest(event(count=1,ts=0), now_ms=0)
    f.ingest(event(count=1,ts=0), now_ms=1)
    f.ingest(event(count=3,ts=20000), now_ms=2)
    f.ingest(event(count=2,ts=10000), now_ms=3)
    f.ingest(event(start=50000,end=75000,ts=50000), now_ms=4)
    assert f.release(900) == []
    out = f.release(1100)
    assert len(out)==1 and out[0]['event_count']==3
    assert f.stats['duplicate_updates']==1 and f.stats['stale_updates']==1
    print('PASS duplicate/stale updates and bounded holdback')


if __name__ == '__main__':
    test_update_replaces_partial()
    test_run_user_isolation()
    test_sorted_and_low_count()
    test_revisions_and_holdback()
    print('ALL 4 OFFLINE TESTS PASSED')
