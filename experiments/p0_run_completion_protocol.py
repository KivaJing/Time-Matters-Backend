#!/usr/bin/env python3
"""P0-T01-11: producer-owned bounded-run completion marker (isolated pilot).

The marker acknowledges exact Kafka records after Producer.flush completes.  It is
NOT a cross-topic transaction, nor an online watermark.  Verification is deliberately
strict: no additional records on the whole P0 source topic may appear after sealing.
"""
from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path
import uuid

RAW_TOPIC = 'raw_state_events_p0'
MARKER_TOPIC = 'p0_run_completion_v1'
VERSION = 'p0-producer-owned-run-completion-v1'


def canonical(obj):
    return json.dumps(obj,sort_keys=True,separators=(',',':'),ensure_ascii=False,
                      allow_nan=False).encode('utf-8')


def digest(obj):
    return hashlib.sha256(canonical(obj)).hexdigest()


def _hash_bytes(data):
    return hashlib.sha256(data or b'').hexdigest()


def record_proof(partition,offset,key,value):
    return {'partition':int(partition),'offset':int(offset),
            'key_sha256':_hash_bytes(key),'value_sha256':_hash_bytes(value)}


def strict_proofs(rows):
    return sorted(rows,key=lambda x:(x['partition'],x['offset']))


def build_marker(run_id, user_id, source_proofs, event_ids,
                 source_highs, source_lows, producer_instance):
    if not run_id.startswith('p0_sealed_'):
        raise ValueError('New producer-owned pilot requires p0_sealed_ run ID')
    if not user_id.startswith('p0_sealed_user_'):
        raise ValueError('Only p0_sealed_user_ test users allowed')
    if not event_ids or len(event_ids)!=len(set(event_ids)):
        raise ValueError('Missing or duplicate source event IDs')
    if len(source_proofs)!=len(event_ids):
        raise ValueError('Number of acknowledged records differs from event IDs')
    proofs = strict_proofs(source_proofs)
    seen={(r['partition'],r['offset']) for r in proofs}
    if len(seen)!=len(proofs):
        raise ValueError('Duplicate acknowledged Kafka offsets')
    highs={str(int(p)):int(v) for p,v in source_highs.items()}
    lows={str(int(p)):int(v) for p,v in source_lows.items()}
    if set(highs)!=set(lows) or any(v!=0 for v in lows.values()):
        raise ValueError('Source archive must be complete from offset zero')
    if any(str(p['partition']) not in highs or p['offset']>=highs[str(p['partition'])]
           or p['offset']<0 for p in proofs):
        raise ValueError('Acknowledged source record beyond Kafka high watermark')
    marker = {'protocol':VERSION,'run_id':run_id,'user_id':user_id,
              'raw_topic':RAW_TOPIC,'closure_type':'PRODUCER_ACKED_LAST_WRITE',
              'producer_instance':producer_instance,
              'expected_raw':len(proofs),'source_record_proofs':proofs,
              'event_ids_sha256':digest(sorted(event_ids)),
              'raw_snapshot_high_offsets':highs,
              'raw_snapshot_low_offsets':lows,
              'sealed_at_ms':time.time_ns()//1_000_000,
              'guarantee':'SINGLE_OWNER_NO_POST_SEAL_WRITES; NOT_AN_ONLINE_WATERMARK'}
    marker['marker_id']=digest(marker)
    return marker


def verify_marker(marker, raw_records, raw_low, raw_high):
    """Fail closed on identity, missing records, added run records, topic movement."""
    from p0_closed_run_audit import parse_message
    if marker.get('protocol')!=VERSION or marker.get('raw_topic')!=RAW_TOPIC:
        raise ValueError('Incorrect marker version/source topic')
    if not str(marker.get('run_id','')).startswith('p0_sealed_'):
        raise ValueError('Marker has unsafe run ID')
    supplied=marker.get('marker_id')
    if not isinstance(supplied,str) or digest({k:v for k,v in marker.items() if k!='marker_id'})!=supplied:
        raise ValueError('Marker identity checksum mismatch')
    if marker.get('closure_type')!='PRODUCER_ACKED_LAST_WRITE':
        raise ValueError('Untrusted completion kind')
    highs={str(p):int(h) for p,h in raw_high.items()}
    lows={str(p):int(l) for p,l in raw_low.items()}
    if highs!=marker['raw_snapshot_high_offsets'] or lows!=marker['raw_snapshot_low_offsets']:
        raise ValueError('SOURCE_OFFSET_MOVED_SINCE_RUN_SEAL: fail closed')
    run_events=[]
    proofs=[]
    for partition,offset,key,value in raw_records:
        obj=parse_message(key,value,is_ksql=False)
        if obj and str(obj.get('run_id'))==marker['run_id']:
            if str(obj.get('user_id'))!=marker['user_id']:
                raise ValueError('Source run contains unexpected user ID')
            eid=obj.get('event_id')
            if not isinstance(eid,str) or not eid:
                raise ValueError('Raw event missing event_id')
            run_events.append(eid)
            proofs.append(record_proof(partition,offset,key,value))
    if len(run_events)!=marker['expected_raw'] or len(run_events)!=len(set(run_events)):
        raise ValueError('Expected source event count or identity violated')
    if digest(sorted(run_events))!=marker['event_ids_sha256']:
        raise ValueError('Source event ID digest mismatch')
    if strict_proofs(proofs)!=marker['source_record_proofs']:
        raise ValueError('SOURCE_BYTES_OR_OFFSETS_CHANGED_SINCE_RUN_SEAL')
    return {'marker_id':supplied,'run_id':marker['run_id'],
            'expected_raw':len(run_events),'verified_record_proofs':len(proofs),
            'source_offsets':highs,'verification':'PRODUCER_RECORD_ACKS_MATCH_SOURCE_ARCHIVE'}


def assert_one_marker(marker_records, run_id):
    found=[]
    for part,off,key,value in marker_records:
        if value is None:
            continue
        obj=json.loads(value)
        if obj.get('run_id')==run_id:
            found.append(obj)
    if len(found)!=1:
        raise ValueError(f'EXACTLY_ONE_RUN_COMPLETION_MARKER_REQUIRED: found {len(found)}')
    return found[0]


def ensure_marker_topic(bootstrap):
    from confluent_kafka.admin import AdminClient,NewTopic
    admin=AdminClient({'bootstrap.servers':bootstrap})
    md=admin.list_topics(timeout=10)
    if MARKER_TOPIC not in md.topics:
        admin.create_topics([NewTopic(MARKER_TOPIC,num_partitions=1,replication_factor=1)])[MARKER_TOPIC].result(timeout=20)
    elif md.topics[MARKER_TOPIC].error:
        raise RuntimeError(f'Unusable P0 marker topic {MARKER_TOPIC}')
    else:
        if len(md.topics[MARKER_TOPIC].partitions)!=1:
            raise RuntimeError('Marker topic must have one partition')


def source_offsets(bootstrap):
    from confluent_kafka import Consumer,TopicPartition
    c=Consumer({'bootstrap.servers':bootstrap,'group.id':'p0_producer_snapshot_'+uuid.uuid4().hex,
                'enable.auto.commit':False})
    try:
        md=c.list_topics(RAW_TOPIC,timeout=10)
        if RAW_TOPIC not in md.topics or md.topics[RAW_TOPIC].error:
            raise RuntimeError('Missing isolated raw P0 topic')
        lows,highs={},{}
        for partition in sorted(md.topics[RAW_TOPIC].partitions):
            low,high=c.get_watermark_offsets(TopicPartition(RAW_TOPIC,partition),timeout=10,cached=False)
            lows[partition],highs[partition]=low,high
        return lows,highs
    finally:
        c.close()


def checked_produce(producer,topic,key,value):
    delivered=[]
    errors=[]
    def cb(error,message):
        if error:
            errors.append(str(error))
        else:
            delivered.append((message.topic(),message.partition(),message.offset()))
    producer.produce(topic,key=key,value=value,on_delivery=cb)
    count=producer.flush(15)
    if count or errors or len(delivered)!=1 or delivered[0][0]!=topic:
        raise RuntimeError(f'Producer delivery unconfirmed topic={topic}: remaining={count}, {errors}')
    return delivered[0]


class SealedProducer:
    """Only single-owner writer; seals after all raw delivery callbacks succeed."""
    def __init__(self,bootstrap,run_id,user_id,producer_instance=None):
        from confluent_kafka import Producer
        self.bootstrap=bootstrap
        self.run_id=run_id
        self.user_id=user_id
        self.instance=producer_instance or uuid.uuid4().hex
        self.p=Producer({'bootstrap.servers':bootstrap,'acks':'all','enable.idempotence':True})
        self.proofs=[]
        self.ids=[]
        self.closed=False

    def send(self,event):
        if self.closed:
            raise RuntimeError('Cannot send source events after producer seal')
        if event.get('run_id')!=self.run_id or event.get('user_id')!=self.user_id:
            raise ValueError('Source identity differs from producer session')
        eid=event.get('event_id')
        if not isinstance(eid,str) or not eid or eid in self.ids:
            raise ValueError('Event ID missing or repeated in producer session')
        raw_key=self.user_id.encode('utf-8')
        raw_value=canonical(event)
        _,partition,offset=checked_produce(self.p,RAW_TOPIC,raw_key,raw_value)
        self.proofs.append(record_proof(partition,offset,raw_key,raw_value))
        self.ids.append(eid)
        return partition,offset

    def seal(self):
        if self.closed:
            raise RuntimeError('Producer already sealed')
        if not self.proofs:
            raise ValueError('Empty run cannot be sealed')
        # Mark the source producer locally closed before publishing the marker.
        self.closed=True
        low,high=source_offsets(self.bootstrap)
        marker=build_marker(self.run_id,self.user_id,self.proofs,self.ids,high,low,self.instance)
        ensure_marker_topic(self.bootstrap)
        checked_produce(self.p,MARKER_TOPIC,self.run_id.encode(),canonical(marker))
        return marker
