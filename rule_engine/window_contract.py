"""Pure aggregate verification extracted from P0 closed-run audit.
The fold is independent of ksqlDB; semantic context is corrected separately.
"""
import json
import math
from collections import defaultdict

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


def membership_keys(row, size_ms, advance_ms):
    """Window membership for one raw observation, independent of CEP output."""
    ts=row['timestamp']; anchor=ts//advance_ms*advance_ms
    for n in range(math.ceil(size_ms/advance_ms)):
        start=anchor-n*advance_ms; end=start+size_ms
        if start<=ts<end:
            yield (row['run_id'],row['user_id'],start,end)


def aggregate_members(key, items):
    """Fold only one newly closable window. Preserve source-offset ordering.

    expected_windows() remains the full-history reference used at terminal audit.
    Items are collected in verified single-partition offset order by the engine.
    """
    if not items: raise ValueError('Empty window membership')
    if any((p,o)>=(q,j) for (p,o,_),(q,j,_) in zip(items,items[1:])):
        raise ValueError('Window membership order violation')
    events=[x[2] for x in items]
    if any((x['run_id'],x['user_id'])!=key[:2] or not key[2]<=x['timestamp']<key[3] for x in events):
        raise ValueError('Window membership mismatch')
    r=dict(run_id=key[0],user_id=key[1],window_start_ms=key[2],window_end_ms=key[3],
           event_count=len(events),last_event_ts_ms=max(x['timestamp'] for x in events),
           last_sent_at_ms=max(x['sent_at_ms'] for x in events))
    for name in NUMERIC_FIELDS:r[name+'_avg']=sum(float(x[name]) for x in events)/len(events)
    for name,op in (('motivation',min),('self_efficacy',min),('craving',max),('stress',max)):
        r[name+('_min' if op is min else '_max')]=op(int(x[name]) for x in events)
    for name in LATEST_FIELDS:r['latest_'+name]=events[-1].get(name)
    return r
