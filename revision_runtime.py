"""Shared contracts for the isolated integrated-revision services.

The local registry is a single-trusted-writer experiment mechanism, NOT a
watermark, distributed authentication service or durable processing guarantee.
"""
import hashlib
import json
import math
import os
import re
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
        if Path(env.get('P2_REPLAY_ALLOWLIST', '')).resolve() != work / 'allow.json':
            raise ValueError('Unsafe admission registry location')
        read_registry(work / 'allow.json')
        if env.get('ENABLE_DROPPED_TOPIC', '').lower() != 'true':
            raise ValueError('Structured drop topic must be enabled')
    if role == 'intervention' and Path(env.get('STATE_FILE', '')).resolve() != work / 'state.json':
        raise ValueError('Unsafe intervention state location')
    return tag


def read_registry(path):
    with open(path, encoding='utf-8') as f:
        registry = json.load(f)
    if not isinstance(registry, dict) or any(
            not isinstance(k, str) or not k or not isinstance(v, str)
            or not re.fullmatch(r'[a-f0-9]{64}', v) for k, v in registry.items()):
        raise ValueError('Malformed trusted registry')
    return registry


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
    registry = read_registry(path) if path.exists() else {}
    for event in events:
        if not isinstance(event, dict) or any(not isinstance(event.get(k), str)
                                              or not event[k] for k in LINEAGE):
            raise ValueError('Missing lineage in registry input')
        if event.get('semantic_status') != 'CONFIRMED' or event.get('scheduler_eligible') is not True:
            raise ValueError('Unconfirmed registry input')
        eid, fp = event['semantic_event_id'], fingerprint(event)
        if eid in registry and registry[eid] != fp:
            raise ValueError('Conflicting semantic fingerprint: ' + eid)
        registry[eid] = fp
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
