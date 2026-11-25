#!/usr/bin/env python3
"""P0-T01-12B: run-scoped verification of existing *v1* producer seals.

Allows unrelated records to be appended to the same multi-partition source
AFTER a producer has sealed one run. Every record for the target run is still
matched by partition, offset, key SHA256 and value SHA256, and the original
run event-ID digest must match. No Kafka writes. This is NOT authentication
of the producer or an online watermark; a single trusted producer owns the run.
"""
from __future__ import annotations
from collections import Counter
from p0_run_completion_protocol import (RAW_TOPIC, VERSION, digest,
    record_proof, strict_proofs)
from p0_closed_run_audit import parse_message


def _offset_dict(obj, label):
    if not isinstance(obj, dict) or not obj:
        raise ValueError(f'{label} must be a nonempty partition-offset mapping')
    out={}
    for k,v in obj.items():
        p=str(int(k))
        if p in out or isinstance(v,bool) or int(v)<0:
            raise ValueError(f'Invalid {label}: {k}:{v}')
        out[p]=int(v)
    return out


def verify_run_scoped_marker(marker, raw_records, raw_low, raw_high):
    """Verify *all* target-run records while permitting unrelated topic appends.

    Input raw_records MUST be a complete snapshot covering each relevant source
    partition from the same low/high bounds passed here. The caller must also
    verify snapshot offsets are stable at the end of certification.
    """
    if marker.get('protocol')!=VERSION or marker.get('raw_topic')!=RAW_TOPIC:
        raise ValueError('Unsupported completion marker version or source topic')
    if marker.get('closure_type')!='PRODUCER_ACKED_LAST_WRITE':
        raise ValueError('Untrusted completion kind')
    run_id=marker.get('run_id')
    user_id=marker.get('user_id')
    if not isinstance(run_id,str) or not run_id.startswith('p0_sealed_') or \
       not isinstance(user_id,str) or not user_id.startswith('p0_sealed_user_'):
        raise ValueError('Run/user identity outside isolated pilot')
    marker_id=marker.get('marker_id')
    if not isinstance(marker_id,str) or digest({k:v for k,v in marker.items()
            if k!='marker_id'})!=marker_id:
        raise ValueError('RUN_MARKER_CHECKSUM_MISMATCH (not a signature)')

    sealed_hi=_offset_dict(marker.get('raw_snapshot_high_offsets'), 'sealed highs')
    sealed_lo=_offset_dict(marker.get('raw_snapshot_low_offsets'), 'sealed lows')
    current_hi=_offset_dict(raw_high,'current highs')
    current_lo=_offset_dict(raw_low,'current lows')
    if set(sealed_hi)!=set(sealed_lo) or set(sealed_hi)!=set(current_hi) or set(sealed_hi)!=set(current_lo):
        raise ValueError('SOURCE_PARTITION_SET_CHANGED_AFTER_SEAL')
    if any(sealed_lo[p]!=0 or current_lo[p]!=sealed_lo[p] for p in sealed_hi):
        raise ValueError('SOURCE_ARCHIVE_TRUNCATED_OR_LOW_OFFSET_CHANGED')
    if any(current_hi[p]<sealed_hi[p] for p in sealed_hi):
        raise ValueError('SOURCE_HIGH_WATERMARK_REGRESSED')

    expected=int(marker.get('expected_raw',-1))
    proofs=marker.get('source_record_proofs')
    if not isinstance(proofs,list) or expected<1 or len(proofs)!=expected:
        raise ValueError('Invalid acknowledged producer record proofs/count')
    acknowledged=set()
    for proof in proofs:
        p=str(int(proof['partition'])); o=int(proof['offset'])
        if p not in sealed_hi or not (sealed_lo[p]<=o<sealed_hi[p]):
            raise ValueError('Proof offset beyond source seal boundary')
        if (p,o) in acknowledged:
            raise ValueError('Duplicate source offset in producer proofs')
        acknowledged.add((p,o))

    found_proofs=[]; event_ids=[]
    for partition,offset,key,value in raw_records:
        p=str(int(partition)); o=int(offset)
        if p not in current_hi or not (current_lo[p]<=o<current_hi[p]):
            raise ValueError('Snapshot record outside claimed source offset range')
        obj=parse_message(key,value,is_ksql=False)
        if obj is None or str(obj.get('run_id'))!=run_id:
            continue
        if obj.get('user_id')!=user_id:
            raise ValueError('TARGET_RUN_UNEXPECTED_USER')
        eid=obj.get('event_id')
        if not isinstance(eid,str) or not eid:
            raise ValueError('TARGET_RUN_MISSING_EVENT_ID')
        # Even if an out-of-contract producer appends to this run after sealing,
        # the auditor MUST find and reject it rather than silently ignoring it.
        if o>=sealed_hi[p]:
            raise ValueError('TARGET_RUN_APPENDED_AFTER_SEAL')
        found_proofs.append(record_proof(partition,offset,key,value))
        event_ids.append(eid)
    if len(found_proofs)!=expected or len(set(event_ids))!=expected:
        raise ValueError('TARGET_RUN_RECORD_COUNT_OR_IDENTITY_MISMATCH')
    if digest(sorted(event_ids))!=marker.get('event_ids_sha256'):
        raise ValueError('TARGET_RUN_EVENT_ID_DIGEST_MISMATCH')
    if strict_proofs(found_proofs)!=strict_proofs(proofs):
        raise ValueError('TARGET_RUN_ACKED_BYTES_OR_OFFSETS_MISMATCH')

    return {'run_id':run_id,'marker_id':marker_id,
            'verified_record_proofs':len(found_proofs),
            'sealed_source_high_offsets':sealed_hi,
            'current_source_high_offsets':current_hi,
            'unrelated_topic_appended_records':sum(current_hi[p]-sealed_hi[p] for p in sealed_hi),
            'verification':'TARGET_RUN_EXACT_RECORD_PROOFS_ALLOW_UNRELATED_APPEND',
            'scope':'TRUSTED_SINGLE_RUN_OWNER; COMPLETE_SNAPSHOT; NOT_ONLINE_WATERMARK',
            'producer_marker_is_signature':False}
