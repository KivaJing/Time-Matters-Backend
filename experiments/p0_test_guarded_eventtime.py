#!/usr/bin/env python3
"""P0-T01 regression: real rules.py, no Kafka, no service writes."""
from __future__ import annotations
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/'rule_engine'))
from p0_guarded_eventtime import GuardedWindowFinalizer, OrderedSemanticEngine

CFG = json.loads((ROOT/'rule_engine'/'config.json').read_text(encoding='utf8'))


def window(start, stress=2.0, craving=2.0, count=2, run='p0_fix_A', user='u', last_ts=None):
    return dict(run_id=run, user_id=user,
                window_start_ms=start, window_end_ms=start+25000,
                event_count=count,
                last_event_ts_ms=start + 20000 if last_ts is None else last_ts,
                craving_avg=craving, stress_avg=stress,
                motivation_avg=8.0, self_efficacy_avg=8.0,
                craving_max=int(round(craving)), stress_max=int(round(stress)),
                latest_receptivity=1)


def seal(eng, run='p0_fix_A', user='u', safe_time=150000):
    eng.advance_verified_watermark(run, user, safe_time, proof='TEST-ONLY-complete-controlled-batch')


def test_a_late_earlier_before_verified_fence():
    eng = OrderedSemanticEngine(CFG)
    eng.on_change(window(5000, stress=4))
    eng.on_change(window(10000, stress=6.5))
    eng.on_change(window(100000, count=1))
    assert not eng.release(), 'Cannot release anything without verified progress'
    eng.on_change(window(0, stress=2.0))  # late older window before valid fence
    seal(eng)
    out = eng.release(wallclock_ms=1795600000000)
    assert [x['window_start_ms'] for x in out] == [0,5000,10000], out
    assert out[-1]['dominant_rule'] == 'R2', out
    assert not eng.finalizer.audit[-1]['outcome'] == 'older_window_after_release'
    print('PASS A: delayed older window correctly inserted before trajectory evaluation -> R2')


def test_b_late_update_before_verified_fence():
    eng = OrderedSemanticEngine(CFG)
    assert eng.on_change(window(0, stress=4.0, count=2)) == 'new'
    eng.on_change(window(100000, count=1))
    assert not eng.release(), 'Future CHANGES event must NOT auto-close a prior window'
    corrected = window(0, stress=7.6667, count=3, last_ts=22000)
    assert eng.on_change(corrected) == 'updated'
    seal(eng)
    out = eng.release()
    assert len(out) == 1 and out[0]['event_count'] == 3, out
    assert abs(out[0]['stress_avg']-7.6667) < 0.0001, out
    assert eng.finalizer.stats['updated_windows'] == 1
    print('PASS B: delayed count=3 correction replaces count=2 before release')


def test_r3_and_run_isolation():
    eng = OrderedSemanticEngine(CFG)
    for start, craving in [(10000,6.5),(0,2.0),(5000,4.0)]:
        eng.on_change(window(start, craving=craving, run='r3run', user='same'))
    for start in [0,5000,10000]:
        eng.on_change(window(start, run='baseline_run', user='same'))
    seal(eng,run='r3run',user='same')
    seal(eng,run='baseline_run',user='same')
    out=eng.release()
    r3=[x for x in out if x['run_id']=='r3run']
    baseline=[x for x in out if x['run_id']=='baseline_run']
    assert r3[-1]['dominant_rule']=='R3',r3
    assert all(x['dominant_rule'] != 'R3' for x in baseline),baseline
    print('PASS C: R3 under shuffled input, no same-user cross-run history contamination')


def test_gap_no_false_trajectory():
    eng=OrderedSemanticEngine(CFG)
    for start,stress in [(0,2),(10000,4),(20000,6.5)]:
        eng.on_change(window(start,stress=stress,run='gap'))
    seal(eng,run='gap')
    out=eng.release()
    assert len(out)==3
    assert all(x['dominant_rule'] != 'R2' for x in out),out
    assert eng.states[('gap','u')].gaps == 2
    print('PASS D: nonconsecutive windows do not trigger 3-consecutive-window R2')


def test_violation_after_fence():
    f=GuardedWindowFinalizer()
    f.ingest(window(5000))
    f.advance_verified_watermark('p0_fix_A','u',150000,proof='TEST-ONLY')
    f.release()
    assert f.ingest(window(0)) == 'older_window_after_release'
    assert f.ingest(window(5000, count=3, last_ts=22000)) == 'update_after_close'
    assert f.stats['older_window_after_release']==1
    assert f.stats['update_after_close']==1
    assert len(f.audit)>0
    print('PASS E: beyond-fence late data audited explicitly (NOT incorrectly accepted)')


def test_no_watermark_and_duplicate():
    f=GuardedWindowFinalizer()
    x=window(0)
    assert f.ingest(x)=='new'
    assert f.ingest(x)=='duplicate'
    assert f.release()==[]
    f.advance_verified_watermark('p0_fix_A','u',30001,proof='TEST-ONLY')
    a=f.release()
    assert len(a)==1 and f.release()==[]
    assert a[0]['finalization_reason']=='explicit_verified_watermark'
    assert a[0]['finalized_at_epoch_ms']==0
    print('PASS F: duplicate updates + one release only, no release before fence')


def main():
    test_a_late_earlier_before_verified_fence()
    test_b_late_update_before_verified_fence()
    test_r3_and_run_isolation()
    test_gap_no_false_trajectory()
    test_violation_after_fence()
    test_no_watermark_and_duplicate()
    print('\nALL 6 P0 GUARDED EVENT-TIME TESTS PASSED')
    print('LIMITATION: explicit fences in these tests are controlled test inputs, not source/Kafka-stream watermarks.')

if __name__=='__main__':
    main()
