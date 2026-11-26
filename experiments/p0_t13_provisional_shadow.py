"""P0-T01-13A: per-user provisional semantic shadow from ksqlDB CHANGES.

WARNING: read-only research reference. Events are NOT confirmed, and are NOT
safe intervention triggers. This code DOES NOT derive any watermark from stream
or wall-clock time and never publishes to Kafka or the production scheduler.

The source changelog for each run/user MUST occupy one Kafka partition. An
incoming row is a new revision by its Kafka (partition, offset), not by
(EVENT_COUNT, LAST_EVENT_TS_MS) which can tie on corrected aggregates.
"""
from __future__ import annotations
from collections import Counter, defaultdict
import hashlib
import json
from typing import Any
import uuid


def canonical(o):
    return json.dumps(o, sort_keys=True, separators=(',', ':'), allow_nan=False,
                      ensure_ascii=False, default=str).encode('utf8')


def fingerprint(o):
    return hashlib.sha256(canonical(o)).hexdigest()


# All fields consumed by rules.py or needed to inspect revisions. ksqlDB
# processing timestamp / wallclock fields are purposely omitted.
FIELDS = ('event_count','craving_avg','stress_avg','motivation_avg',
          'self_efficacy_avg','craving_max','stress_max','motivation_min',
          'self_efficacy_min','latest_receptivity','latest_strategy_use',
          'latest_is_moving','latest_in_meeting','latest_location_type',
          'last_event_ts_ms')


class ProvisionalSemanticShadow:
    """Recompute whole single-user trajectory after each Kafka changelog update.

    Recompute is deliberately expensive and bounded to experimental user traces:
    updates to older windows may change R2/R3 for *later* windows. No admission,
    online finalization, checkpoints, or production claims are made here.
    """
    def __init__(self, config: dict, *, advance_ms: int = 5000,
                 min_events: int = 2, max_windows_per_group: int = 5000):
        if advance_ms <= 0 or min_events < 1 or max_windows_per_group < 1:
            raise ValueError('Invalid shadow parameters')
        self.config = config
        self.advance_ms = advance_ms
        self.min_events = min_events
        self.max_windows_per_group = max_windows_per_group
        self.latest: dict[tuple, dict] = {}
        self.group_partitions: dict[tuple, int] = {}
        self.group_last_offset: dict[tuple, int] = {}
        self.group_last_offset_hash: dict[tuple, str] = {}
        self.selected: dict[tuple, dict] = {}
        self.revisions: dict[tuple, int] = defaultdict(int)
        self.transitions: list[dict] = []
        self.stats = Counter()

    @staticmethod
    def key(row: dict) -> tuple:
        k = (str(row['run_id']), str(row['user_id']),
             int(row['window_start_ms']), int(row['window_end_ms']))
        if k[3] <= k[2]:
            raise ValueError('Invalid window endpoints')
        return k

    @staticmethod
    def stable_id(k: tuple) -> str:
        return str(uuid.uuid5(uuid.NAMESPACE_URL, '|'.join(map(str,
                    ('p0-T13A-shadow',)+k))))

    def _evaluate_group(self, group: tuple) -> dict:
        from p0_guarded_eventtime import _ConsecutiveStateStore
        from rules import evaluate_rules
        states = _ConsecutiveStateStore(self.config, self.advance_ms)
        result = {}
        all_rows = sorted(((k, v) for k, v in self.latest.items() if k[:2] == group),
                          key=lambda kv: kv[0][2:])
        for k, row in all_rows:
            if int(row['event_count']) < self.min_events:
                continue
            evaluated = evaluate_rules(row, self.config, states)
            result[k] = {
                'rule_id': evaluated['rule_id'] if evaluated else None,
                'semantic_type': evaluated['semantic_type'] if evaluated else None,
                'severity': evaluated['severity'] if evaluated else None,
                'all_candidates': [r['rule_id'] for r in evaluated['all_candidates']]
                                  if evaluated else [],
                'evidence_sha256': fingerprint({field:row.get(field) for field in FIELDS}),
                'event_count': int(row['event_count']),
            }
        return result

    def on_change(self, partition: int, offset: int, row: dict) -> list[dict]:
        k = self.key(row)
        group = k[:2]
        part, off = int(partition), int(offset)
        if part < 0 or off < 0:
            raise ValueError('Invalid partition or offset')
        if int(row['event_count']) <= 0:
            raise ValueError('Invalid aggregate count')
        if group in self.group_partitions and self.group_partitions[group] != part:
            raise ValueError('RUN_USER_CHANGELOG_CROSSES_PARTITIONS')
        previous_off = self.group_last_offset.get(group, -1)
        new_hash = fingerprint(row)
        if off < previous_off:
            raise ValueError('CHANGES_OFFSET_REGRESSION')
        if off == previous_off:
            if self.group_last_offset_hash[group] != new_hash:
                raise ValueError('SAME_KAFKA_OFFSET_CONFLICTING_PAYLOAD')
            self.stats['repeat_delivery_ignored'] += 1
            return []
        self.group_partitions[group] = part
        self.group_last_offset[group] = off
        self.group_last_offset_hash[group] = new_hash
        existing = [key for key in self.latest if key[:2] == group]
        if k not in self.latest and len(existing) >= self.max_windows_per_group:
            raise RuntimeError('SHADOW_WINDOW_LIMIT_EXCEEDED')
        self.latest[k] = dict(row)
        next_state = self._evaluate_group(group)
        prior = {x:v for x,v in self.selected.items() if x[:2] == group}
        emitted = []
        for key in sorted(set(prior) | set(next_state), key=lambda x:x[2:]):
            before = prior.get(key)
            after = next_state.get(key)
            if before == after:
                continue
            self.revisions[key] += 1
            if before is None:
                change_type = 'PROVISIONAL_NEW'
            elif after is None or (before['rule_id'] is not None and after['rule_id'] is None):
                change_type = 'PROVISIONAL_RETRACT'
            else:
                change_type = 'PROVISIONAL_REVISE'
            transition = {
                'run_id':key[0], 'user_id':key[1],
                'window_start_ms':key[2], 'window_end_ms':key[3],
                'provisional_id':self.stable_id(key),
                'revision':self.revisions[key],
                'transition':change_type,
                'before_rule':before['rule_id'] if before else None,
                'after_rule':after['rule_id'] if after else None,
                'before_severity':before['severity'] if before else None,
                'after_severity':after['severity'] if after else None,
                'source_changes_partition':part,
                'source_changes_offset':off,
                'certified':False,
                'scheduler_eligible':False,
            }
            emitted.append(transition)
            self.transitions.append(transition)
            self.stats[change_type] += 1
        for key in prior:
            self.selected.pop(key)
        self.selected.update(next_state)
        self.stats['processed_changes'] += 1
        return emitted

    def results(self, run_id: str) -> dict:
        selected = {k:v for k,v in self.selected.items() if k[0] == run_id}
        return {'run_id':run_id,
                'snapshot_count':sum(1 for k in self.latest if k[0] == run_id),
                'evaluated_windows':len(selected),
                'active_dominant':dict(Counter((v['rule_id'] or 'NO_MATCH') for v in selected.values())),
                'transitions': [r for r in self.transitions if r['run_id'] == run_id],
                'transition_counts':dict(Counter(r['transition'] for r in self.transitions if r['run_id'] == run_id)),
                'safety':'PROVISIONAL_SHADOW_ONLY; REQUIRES SEPARATE AUTHORITATIVE CONFIRMATION'}

    def compare_certified_events(self, run_id: str, certified_events: list[dict]) -> dict:
        """Only call with output from a successful external run-scoped archive audit."""
        provisional = {k:v['rule_id'] for k,v in self.selected.items() if k[0] == run_id
                       and v['rule_id'] is not None}
        certified = {}
        for event in certified_events:
            k = (str(event['run_id']),str(event['user_id']),
                 int(event['source_window_start_ms']),int(event['source_window_end_ms']))
            if event['run_id'] != run_id or k in certified:
                raise ValueError('CERTIFIED_EVENT_IDENTITY_MISMATCH')
            certified[k] = event['rule_id']
        discrepancies = [{'key':list(k),'shadow_rule':provisional.get(k),
                          'certified_rule':certified.get(k)}
                         for k in sorted(set(provisional)|set(certified))
                         if provisional.get(k)!=certified.get(k)]
        return {'pass': not discrepancies,
                'shadow_active_events':len(provisional),
                'certified_events':len(certified),
                'discrepancies':discrepancies[:30],
                'scope':'REPLAY-TO-SEALED-ARCHIVE-COMPARISON; NOT ONLINE CONFIRMATION'}
