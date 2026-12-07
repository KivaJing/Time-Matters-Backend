"""R2/R3 trajectory evidence from verified event-time data.

All methods retain the 3-point, strictly rising, delta >= 2 rule. They
change the support of each point, not the threshold. Scene labels are never
used in detection. Evidence can recur in overlapping output windows; count
unique support separately from candidate windows. Research configurations,
not calibrated clinical predictors.
"""
from bisect import bisect_right
from collections import deque

MODES = ('hopping', 'disjoint', 'raw')
FIELDS = {'R2': 'stress', 'R3': 'craving'}
DELTA = 2.0
BIN_MS = 10000
MAX_GAP_MS = 15000


def rising(values, *, delta=DELTA, points=3):
    return (len(values) == points and points >= 2 and
            all(a < b for a,b in zip(values, values[1:])) and values[-1] - values[0] >= delta)


class PrefixIndex:
    """Only construct from a checksum-verified prefix, not unverified suffix.

    Equal event times are represented by the highest broker offset, so a
    timestamp cannot be counted twice as a temporal increase. Offset order
    does not otherwise determine the trajectory.
    """
    def __init__(self, rows):
        by_time = {}
        for partition, offset, e in sorted(rows, key=lambda x: (x[2]['timestamp'], x[1])):
            by_time[e['timestamp']] = (partition, offset, e)
        self.times = sorted(by_time)
        self.rows = [by_time[t] for t in self.times]

    def groups(self, mode, anchor, *, max_gap_ms=MAX_GAP_MS, points=3):
        stop = bisect_right(self.times, anchor)
        if not stop or self.times[stop-1] != anchor:
            raise ValueError('Trajectory anchor absent from verified raw prefix')
        if mode == 'raw':
            selected = self.rows[max(0, stop-points):stop]
            if len(selected) != points:
                return [], 'INSUFFICIENT_DISTINCT_TIMESTAMPS'
            if any(b[2]['timestamp']-a[2]['timestamp'] > max_gap_ms for a,b in zip(selected,selected[1:])):
                return [], 'OBSERVATION_GAP'
            return [[p[2]] for p in selected], None
        if mode != 'disjoint':
            raise ValueError('Unsupported raw trajectory method')
        # Three disjoint (left, right] bins ending at the latest observation
        # in the current confirmed window, not at a future window boundary.
        edges = [anchor-3*BIN_MS, anchor-2*BIN_MS, anchor-BIN_MS, anchor]
        idx = [bisect_right(self.times, t) for t in edges]
        groups = [[x[2] for x in self.rows[a:b]] for a,b in zip(idx,idx[1:])]
        if any(not g for g in groups):
            return [], 'EMPTY_DISJOINT_BIN'
        return groups, None


def raw_evidence(mode, prefix, anchor, *, delta=DELTA, max_gap_ms=MAX_GAP_MS, points=3):
    # Optional parameters are used by the offline research screening only.
    # Existing live callers retain the original 06C2 settings.
    if not (0 < delta <= 10 and type(points) is int and 2 <= points <= 4 and type(max_gap_ms) is int and max_gap_ms > 0):
        raise ValueError('Invalid trajectory research parameters')
    if mode != 'raw' and (delta, max_gap_ms, points) != (DELTA, MAX_GAP_MS, 3):
        raise ValueError('Non-default parameters require raw trajectory mode')
    groups, reason = prefix.groups(mode, anchor, max_gap_ms=max_gap_ms, points=points)
    evidence = {}
    for rule, field in FIELDS.items():
        values = [sum(float(e[field]) for e in g)/len(g) for g in groups]
        evidence[rule] = dict(method=mode, anchor_event_time_ms=anchor,
                              values=values, support_event_ids=[[e['event_id'] for e in g] for g in groups],
                              support_timestamps_ms=[[e['timestamp'] for e in g] for g in groups],
                              delta=values[-1]-values[0] if values else None,
                              matched=rising(values, delta=delta, points=points), unavailable_reason=reason)
    return evidence


class HoppingEvidence:
    """Mirror the existing contiguous min-count history, solely for audit."""
    def __init__(self, advance_ms):
        self.advance = advance_ms
        self.history = deque(maxlen=3)

    def append(self, row, members):
        if self.history and row['window_start_ms']-self.history[-1][0]['window_start_ms'] != self.advance:
            self.history.clear()
        self.history.append((row, members))
        result = {}
        for rule,field in FIELDS.items():
            values = [float(r[field+'_avg']) for r,_ in self.history]
            result[rule] = dict(method='hopping', anchor_event_time_ms=row['last_event_ts_ms'],
                values=values, support_event_ids=[[e['event_id'] for e in g] for _,g in self.history],
                support_timestamps_ms=[[e['timestamp'] for e in g] for _,g in self.history],
                delta=values[-1]-values[0] if len(values)==3 else None,
                matched=rising(values), unavailable_reason=None if len(values)==3 else 'INSUFFICIENT_CONTIGUOUS_WINDOWS',
                support_window_starts_ms=[r['window_start_ms'] for r,_ in self.history])
        return result
