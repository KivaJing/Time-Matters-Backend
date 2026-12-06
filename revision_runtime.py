"""Shared contracts for the isolated integrated-revision services.

The local registry is a single-trusted-writer experiment mechanism, NOT a
watermark, distributed authentication service or durable processing guarantee.
"""
import hashlib
import json
import math
import os
import re
import sqlite3
import time
from contextlib import closing
import tempfile
from pathlib import Path

LINEAGE = ('semantic_event_id', 'source_window_id', 'fence_marker_id',
           'source_prefix_sha256', 'run_id', 'user_id')
ROLE_TOPICS = {
    'scheduler': {'IN_TOPIC': 'input', 'OUT_REQUEST_TOPIC': 'full',
                  'OUT_FAST_REQUEST_TOPIC': 'fast', 'OUT_REASONING_TOPIC': 'reasoning',
                  'OUT_DROPPED_TOPIC': 'dropped', 'P2_AUDIT_TOPIC': 'audit'},
    'fast': {'IN_TOPIC': 'fast', 'OUT_TOPIC': 'reasoning',
             'P2_DOWNSTREAM_AUDIT': 'downstream'},
    'full': {'IN_TOPIC': 'full', 'OUT_TOPIC': 'reasoning',
             'P2_DOWNSTREAM_AUDIT': 'downstream'},
    'intervention': {'IN_TOPIC': 'reasoning', 'OUT_TOPIC': 'intervention',
                     'P2_DOWNSTREAM_AUDIT': 'downstream'},
}


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False, allow_nan=False).encode('utf-8')


def fingerprint(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def audit_id(topic, partition, offset, outcome):
    return 'rev-audit:' + fingerprint([topic, partition, offset, outcome])


def validate_service_scope(role, env=None):
    """Fail before connecting to Kafka if any service can touch a legacy topic."""
    env = os.environ if env is None else env
    tag = env.get('REVISION_RUN_TAG', '')
    if not re.fullmatch(r'rev_[a-f0-9]{12}', tag):
        raise ValueError('Missing or invalid REVISION_RUN_TAG; isolated revision only')
    for key, suffix in ROLE_TOPICS[role].items():
        if env.get(key) != tag + '_' + suffix:
            raise ValueError('Unsafe topic configuration: ' + key)
    if env.get('GROUP_ID') != tag + '_' + role:
        raise ValueError('Unsafe consumer group')
    work = Path(env.get('REVISION_WORK_DIR', '')).resolve()
    if not work.is_dir() or work.name != tag:
        raise ValueError('Invalid revision working directory')
    if role == 'scheduler':
        read_registry(registry_path_for_scope(work,env.get('P2_REPLAY_ALLOWLIST','')))
        if env.get('ENABLE_DROPPED_TOPIC', '').lower() != 'true':
            raise ValueError('Structured drop topic must be enabled')
    if role == 'intervention' and Path(env.get('STATE_FILE', '')).resolve() != work / 'state.json':
        raise ValueError('Unsafe intervention state location')
    return tag


def registry_path_for_scope(work,path):
    work=Path(work).resolve(); path=Path(path).resolve()
    if path not in (work/'allow.json',work/'allow.sqlite3'):
        raise ValueError('Unsafe admission registry location')
    return path


def _db_read(path):
    return sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=5)


def _validate_registry(registry):
    if not isinstance(registry,dict) or any(not isinstance(k,str) or not k or not isinstance(v,str) or not re.fullmatch(r'[a-f0-9]{64}',v) for k,v in registry.items()):
        raise ValueError('Malformed trusted registry')
    return registry


def read_registry(path):
    path=Path(path)
    if path.suffix=='.sqlite3':
        with closing(_db_read(path)) as db:
            return _validate_registry(dict(db.execute('SELECT semantic_id, fingerprint FROM authorized')))
    with open(path, encoding='utf-8') as f:
        registry = json.load(f)
    return _validate_registry(registry)


class RegistryLookup:
    """Mapping-like point lookup; JSON remains supported for historical replay."""
    def __init__(self,path):self.path=Path(path)
    def get(self,eid):
        if self.path.suffix!='.sqlite3':return read_registry(self.path).get(eid)
        with closing(_db_read(self.path)) as db:
            row=db.execute('SELECT fingerprint FROM authorized WHERE semantic_id=?',(eid,)).fetchone()
        if row is None:return None
        return _validate_registry({eid:row[0]})[eid]


def _registry_entries(events):
    result={}
    for event in events:
        if not isinstance(event,dict) or any(not isinstance(event.get(k),str) or not event[k] for k in LINEAGE):
            raise ValueError('Missing lineage in registry input')
        if event.get('semantic_status')!='CONFIRMED' or event.get('scheduler_eligible') is not True:
            raise ValueError('Unconfirmed registry input')
        eid,fp=event['semantic_event_id'],fingerprint(event)
        if eid in result and result[eid]!=fp:raise ValueError('Conflicting semantic fingerprint: '+eid)
        result[eid]=fp
    return result


def _register_sqlite(path,entries):
    # Single trusted writer; one transaction per call; never replace an ID.
    # SQLite durability does not make the subsequent Kafka publication atomic.
    if not path.exists():
        fd=os.open(path,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600);os.close(fd)
    with closing(sqlite3.connect(path,timeout=5)) as db, db:
        db.execute('PRAGMA synchronous=FULL')
        db.execute('BEGIN IMMEDIATE')
        db.execute('CREATE TABLE IF NOT EXISTS authorized (semantic_id TEXT PRIMARY KEY NOT NULL, fingerprint TEXT NOT NULL) WITHOUT ROWID')
        for eid,fp in entries.items():
            old=db.execute('SELECT fingerprint FROM authorized WHERE semantic_id=?',(eid,)).fetchone()
            if old is not None and old[0]!=fp:raise ValueError('Conflicting semantic fingerprint: '+eid)
            if old is None:db.execute('INSERT INTO authorized VALUES (?,?)',(eid,fp))


def admission_error(event, registry, seen):
    if not isinstance(event, dict) or any(not isinstance(event.get(k), str)
                                          or not event[k] for k in LINEAGE):
        return 'MISSING_LINEAGE'
    if event.get('semantic_status') != 'CONFIRMED' or event.get('scheduler_eligible') is not True:
        return 'NOT_CONFIRMED_OR_ELIGIBLE'
    eid = event['semantic_event_id']
    if registry.get(eid) != fingerprint(event):
        return 'UNAUTHORIZED_FINGERPRINT'
    if eid in seen:
        return 'DUPLICATE_SEMANTIC_ID'
    return None


def register_events(path, events):
    """Atomic append-only registry update; only the trusted controller may call.

    Call only AFTER upstream verification; this function does not verify windows.
    Single writer, no concurrent writers or restart recovery guarantee.
    """
    path = Path(path)
    entries=_registry_entries(events)
    if path.suffix=='.sqlite3':return _register_sqlite(path,entries)
    registry = read_registry(path) if path.exists() else {}
    for eid,fp in entries.items():
        if eid in registry and registry[eid]!=fp:raise ValueError('Conflicting semantic fingerprint: '+eid)
        registry[eid]=fp
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
            tmp = Path(f.name)
            f.write(canonical(registry))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if tmp is not None and tmp.exists():
            tmp.unlink()


def model_output_audit(role, raw_text, parsed, err):
    """Strict raw JSON schema check, separate from the legacy permissive parser.

    No effect on normalization or route/decision. Reject duplicate keys, extra
    fields and non-finite numbers. A recovered object can be parseable but not
    strictly valid raw JSON.
    """
    def unique_pairs(pairs):
        result = {}
        for k, v in pairs:
            if k in result:
                raise ValueError('duplicate key')
            result[k] = v
        return result
    strict = None
    if raw_text is not None:
        try:
            strict = json.loads(raw_text, object_pairs_hook=unique_pairs,
                                parse_constant=lambda x: (_ for _ in ()).throw(ValueError(x)))
        except (ValueError, TypeError):
            pass
    expected = {'urgency', 'intervention_type'} if role == 'fast' else {'urgency', 'decision', 'confidence'}
    valid = (isinstance(strict, dict) and set(strict) == expected
             and type(strict.get('urgency')) is int and 0 <= strict['urgency'] <= 100)
    if valid and role == 'fast':
        valid = strict['intervention_type'] in ('none', 'stress_regulation', 'craving_coping')
    elif valid and role == 'full':
        c = strict['confidence']
        valid = (strict['decision'] in ('MONITOR', 'INTERVENE', 'SUPPRESS')
                 and type(c) in (float, int) and 0 <= c <= 1 and math.isfinite(c))
    # Ensure telemetry itself is valid JSON even if a permissive parser recovered NaN.
    try:
        canonical(parsed)
        parsed_audit = parsed
    except (ValueError, TypeError):
        parsed_audit = None
    return {'raw_model_response': raw_text, 'parsed_model_result': parsed_audit,
            'parse_success': err is None and isinstance(parsed, dict),
            'raw_schema_valid': bool(valid), 'fallback_used': err is not None,
            'model_error': err}


def attach_model_audit(out, audit, role):
    keys = ('risk_level', 'urgency', 'decision', 'intervention_type',
            'recommendations', 'rationale', 'confidence')
    normalized = {k: out.get(k) for k in keys}
    parsed = audit['parsed_model_result']
    parsed = parsed if isinstance(parsed, dict) else {}
    changes = {k: {'raw_present': k in parsed, 'raw': parsed.get(k), 'normalized': v}
               for k, v in normalized.items()
               if k not in parsed or type(parsed[k]) is not type(v) or parsed[k] != v}
    out['model_output_audit'] = {**audit, 'normalized_result': normalized,
                                 'normalization_changes': changes,
                                 'contract': role + '-legacy-prompt-strict-v1'}
    return out


# Versioned engineering contract for semantic output, not a clinical guideline.
SEMANTIC_GUARD_VERSION = 'semantic-output-v1'
SEMANTIC_CATEGORIES = {
    'COMBINED_RELAPSE_RISK': ('craving_coping', 'stress_regulation'),
    'RISING_STRESS_TRAJECTORY': ('stress_regulation',),
    'RISING_CRAVING_TRAJECTORY': ('craving_coping',),
    'SUSTAINED_ELEVATED_CRAVING': ('craving_coping',),
    'ELEVATED_CRAVING': ('craving_coping',),
    'ELEVATED_STRESS': ('stress_regulation',),
    'LOW_MOTIVATION': ('craving_coping', 'stress_regulation'),
    'LOW_SELF_EFFICACY': ('stress_regulation', 'craving_coping'),
}


def guard_model_output(out, request, audit, role):
    """Preserve model urgency/action unless safety or schema contract fails.

    Category repair is deterministic postprocessing, not model improvement.
    Invalid schema/transport errors yield explicit MONITOR fallback; do not
    invent high-confidence model decisions or silently promote urgency.
    """
    keys = ('decision', 'urgency', 'intervention_type', 'risk_level',
            'confidence', 'recommendations', 'rationale')
    before = {k: out.get(k) for k in keys}
    reasons = []
    semantic = request.get('semantic_type')
    schema_failure = not audit['raw_schema_valid']
    execution_failure = bool(audit['fallback_used'])
    if schema_failure or execution_failure:
        reasons.append('MODEL_EXECUTION_ERROR' if execution_failure else 'RAW_SCHEMA_REJECTED')
        out.update(decision='MONITOR', urgency=0, risk_level='UNKNOWN',
                   intervention_type='none', confidence=0.0, recommendations=[],
                   error=out.get('error') or 'RAW_SCHEMA_REJECTED',
                   reasoning_mode='fast_llm_fallback' if role == 'fast' else 'llm_fallback')
    if semantic == 'LOW_RECEPTIVITY_CONTEXT' or request.get('evidence', {}).get('latest_receptivity') == 0:
        if out['decision'] != 'SUPPRESS' or out['urgency'] > 20 or out['intervention_type'] != 'none' or out['risk_level'] != 'MODERATE':
            reasons.append('LOW_RECEPTIVITY_SUPPRESSION')
        out.update(decision='SUPPRESS', urgency=min(out['urgency'], 20),
                   intervention_type='none', risk_level='MODERATE', recommendations=[])
    elif out['decision'] == 'INTERVENE' and out['urgency'] < 60:
        # The actual backend cannot deliver an intervention below this threshold.
        reasons.append('INTERVENTION_BELOW_DELIVERY_THRESHOLD')
        out.update(decision='MONITOR', intervention_type='none', recommendations=[])
    elif out['decision'] == 'INTERVENE':
        allowed = SEMANTIC_CATEGORIES.get(semantic, ())
        selected = {c.strip() for c in str(out['intervention_type']).split(',')}
        if not allowed:
            reasons.append('UNKNOWN_SEMANTIC_TYPE')
            out.update(decision='MONITOR', intervention_type='none', recommendations=[])
        elif not selected or not selected.issubset(allowed):
            reasons.append('MISSING_OR_INCOMPATIBLE_CATEGORY')
            out.update(intervention_type=', '.join(allowed) if semantic == 'COMBINED_RELAPSE_RISK' else allowed[0], recommendations=[])
    elif out['intervention_type'] != 'none':
        reasons.append('NON_INTERVENTION_CATEGORY_REMOVED')
        out.update(intervention_type='none', recommendations=[])
    if reasons:
        out['rationale'] = 'Semantic output guard: ' + ', '.join(reasons)
        # Confidence is model metadata, not confidence in deterministic repair.
        out['confidence'] = 0.0
    after = {k: out.get(k) for k in keys}
    audit = {**audit, 'fallback_used': execution_failure or schema_failure,
             'semantic_guard': {'version': SEMANTIC_GUARD_VERSION,
                                'reasons': reasons, 'changed': before != after,
                                'before': before, 'after': after,
                                'execution_failure': execution_failure,
                                'schema_rejected': schema_failure and not execution_failure}}
    return attach_model_audit(out, audit, role), ('fallback' if audit['fallback_used'] else 'ok')


def upstream_scope(env=None):
    """Derive all upstream names from the isolated tag, never from legacy env."""
    env = os.environ if env is None else env
    tag = env.get('REVISION_RUN_TAG', '')
    work = Path(env.get('REVISION_WORK_DIR', '')).resolve()
    if not re.fullmatch(r'rev_[a-f0-9]{12}', tag) or not work.is_dir() or work.name != tag:
        raise ValueError('Unsafe revision upstream scope')
    return tag, work, {k: tag + '_' + k for k in ('raw', 'progress', 'changes', 'input')}


def source_prefix_next(previous, offset, key, value):
    """Hash the actual serialized record and its single-partition position."""
    return fingerprint([previous, 0, offset, hashlib.sha256(key).hexdigest(),
                        hashlib.sha256(value).hexdigest()])


def progress_marker(tag, user, count, prefix, previous, safe_time_ms, terminal, now_ms):
    marker = dict(protocol='rev-source-progress-v1', raw_topic=tag+'_raw',
                  run_id=tag, user_id=user, count=count, prefix_sha256=prefix,
                  previous_marker_id=previous, safe_time_ms=safe_time_ms,
                  terminal=terminal, marker_emitted_at_ms=now_ms)
    marker['marker_id'] = fingerprint(marker)
    return marker


def write_json_atomic(path, data):
    path = Path(path)
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_bytes(canonical(data))
    tmp.replace(path)



class DeltaJournal:
    """Linear-size evidence journal + small atomic status checkpoint.

    Only new list entries are serialized per checkpoint. Final full JSON reports
    are still written by each service for compatibility. Not a recovery/outbox
    protocol: a hard kill can lose unflushed local evidence; fail the run.
    """
    def __init__(self,work,name,interval_sec=2):
        if interval_sec<=0:raise ValueError('Invalid checkpoint interval')
        self.path=Path(work)/(name+'_records.jsonl')
        self.status_path=Path(work)/(name+'_status.json')
        with self.path.open('xb'):pass
        self.interval_sec=interval_sec;self.cursor={};self.last=None

    def checkpoint(self,streams,status,force=False):
        now=time.monotonic()
        if not force and self.last is not None and now-self.last<self.interval_sec:return False
        counts={k:len(v) for k,v in streams.items()}
        if set(self.cursor)-set(counts) or any(counts[k]<n for k,n in self.cursor.items()):
            raise ValueError('Evidence streams must be append-only')
        with self.path.open('ab') as f:
            for k,rows in streams.items():
                for i in range(self.cursor.get(k,0),len(rows)):
                    f.write(canonical({'stream':k,'index':i,'record':rows[i]})+b'\n')
            f.flush();os.fsync(f.fileno())
        self.cursor=counts
        write_json_atomic(self.status_path,{**status,'journal_counts':counts,'checkpoint_epoch_ms':time.time_ns()//1000000})
        self.last=now;return True



def verify_delta_journal(path,streams):
    """Reconcile every journal entry against its final ordered stream."""
    positions={k:0 for k in streams}
    with open(path,'rb') as f:
        for line in f:
            v=json.loads(line);k=v['stream']
            if k not in positions or v['index']!=positions[k] or positions[k]>=len(streams[k]):
                raise ValueError('Journal index discontinuity')
            if v['record']!=streams[k][positions[k]]:raise ValueError('Journal value mismatch')
            positions[k]+=1
    if positions!={k:len(v) for k,v in streams.items()}:raise ValueError('Incomplete evidence journal')
    return positions
