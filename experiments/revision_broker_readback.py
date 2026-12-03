"""Independent read-only broker verification for isolated revision topics."""
import json
import re
import time
import uuid


def make_reader(bootstrap):
    from confluent_kafka import Consumer
    return Consumer({'bootstrap.servers':bootstrap, 'group.id':'rev_readback_'+uuid.uuid4().hex,
                     'enable.auto.commit':False, 'enable.auto.offset.store':False,
                     'allow.auto.create.topics':False, 'auto.offset.reset':'error'})


def topic_partition(name, offset=None):
    from confluent_kafka import TopicPartition
    if not re.fullmatch(r'rev_[a-f0-9]{12}_[a-z]+', name):
        raise ValueError('Refusing non-revision topic '+name)
    return TopicPartition(name,0) if offset is None else TopicPartition(name,0,offset)


def broker_bounds(client, topics, timeout=20):
    """Fetch every partition separately; never infer missing offsets as zero."""
    deadline=time.monotonic()+timeout
    result={}
    for name in topics:
        tp=topic_partition(name)
        while True:
            remaining=deadline-time.monotonic()
            if remaining<=0: raise TimeoutError('Incomplete broker watermark query: '+name)
            try:
                low,high=client.get_watermark_offsets(tp,timeout=min(2,remaining),cached=False)
            except Exception as exc:
                if time.monotonic()>=deadline: raise TimeoutError('Watermark query failed: '+name) from exc
                time.sleep(.1);continue
            if type(low) is not int or type(high) is not int or not 0<=low<=high:
                raise ValueError('Invalid broker bounds: '+name)
            result[name]=(low,high);break
    return result


def read_exact(client, name, expected, *, parse, timeout=30, check=None):
    """Read from offset zero, rejecting truncation, compaction gaps or extra records."""
    bounds=broker_bounds(client,[name],timeout=min(10,timeout))[name]
    if bounds!=(0,len(expected)):
        raise ValueError(f'{name}: broker bounds {bounds} != {(0,len(expected))}')
    client.assign([topic_partition(name,0)])
    deadline=time.monotonic()+timeout
    for i,row in enumerate(expected):
        if row['offset']!=i or row.get('partition',0)!=0:
            raise ValueError('Archived offset discontinuity: '+name)
        while True:
            remaining=deadline-time.monotonic()
            if remaining<=0: raise TimeoutError(f'{name}: missing offset {i}')
            m=client.poll(min(1,remaining))
            if m is None:continue
            if m.error():raise RuntimeError(str(m.error()))
            break
        if (m.topic(),m.partition(),m.offset())!=(name,0,i):
            raise ValueError(f'{name}: broker offset mismatch at {i}')
        if parse(m.key(),m.value())!=row['value']:
            raise ValueError(f'{name}: value mismatch at {i}')
        if check:check(m,row)
    client.unassign()
    return len(expected)
