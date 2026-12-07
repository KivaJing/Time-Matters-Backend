#!/usr/bin/env python3
"""Real isolated Kafka/ksqlDB late-data negative control, no downstream writes.
Same four records with 55s disorder, 5s versus 65s grace. Local invocation of
actual ConfirmedPipeline consumes the real broker snapshots. A known missing
membership must block certification, not be silently treated as a valid run.
"""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from ksqldb.deploy_ksql import deploy_revision, http_post_json
from revision_runtime import canonical, source_prefix_next, progress_marker, write_json_atomic
from rule_engine.window_contract import expected_windows, compare_windows, parse_message, membership_keys
from rule_engine.confirmed_pipeline import ConfirmedPipeline
from revision_broker_readback import make_reader, topic_partition, broker_bounds, read_exact


def assess(tag, grace, raw, marker, changes, cfg, build_semantic):
    """Independently verify expected loss, then exercise actual release contract."""
    cfg=copy.deepcopy(cfg);cfg['confirmed_pipeline'].update(grace_ms=grace*1000,state_precision='continuous',trajectory_mode='raw',bounded_disorder=True,publication_policy='all_matched_windows')
    source=[(0,r['offset'],r['value']) for r in raw]
    full=expected_windows(source);without_late=expected_windows([r for r in source if r[1]!=2])
    latest={}
    for r in changes:
        v=r['value'];latest[(v['run_id'],v['user_id'],v['window_start_ms'],v['window_end_ms'])]=v
    mismatch=compare_windows(full,latest)
    missing_memberships=sum(full[k]['event_count']-latest.get(k,{}).get('event_count',0) for k in full)
    missing_details=[dict(window=list(k),expected_count=v['event_count'],actual_count=latest.get(k,{}).get('event_count',0)) for k,v in full.items() if v['event_count']!=latest.get(k,{}).get('event_count',0)]
    engine=ConfirmedPipeline(tag,['user_1'],cfg,build_semantic)
    for r in raw:engine.on_raw(0,r['offset'],b'user_1',canonical(r['value']))
    engine.on_marker(0,0,b'user_1',canonical(marker))
    for r in changes:engine.on_change(0,r['offset'],None,canonical(r['value']))
    local=[]
    def capture(e):
        local.append(e);return {'partition':0,'offset':len(local)-1,'scope':'LOCAL_CAPTURE_NO_DOWNSTREAM_TOPIC'}
    released=engine.advance_ready(capture,lambda:time.time_ns()//1000000)
    result=dict(grace_sec=grace,expected_windows=len(full),observed_windows=len(latest),missing_window_memberships=missing_memberships,
                mismatch_examples=mismatch,missing_membership_details=missing_details,late_event_id=raw[2]['value']['event_id'],actual_matches_full=not mismatch,actual_matches_without_late=not compare_windows(without_late,latest),
                terminal_marker_verified=bool(released),engine_complete=engine.complete(),local_semantic_count=len(local),engine_report=engine.report())
    if grace==5:
        result['pass_']=bool(missing_memberships==5 and mismatch and result['actual_matches_without_late'] and released==0 and not engine.complete() and not local and engine.wait_reasons)
    elif grace==65:
        result['pass_']=bool(missing_memberships==0 and not mismatch and released==1 and engine.complete())
    else:raise ValueError('Unexpected probe grace')
    if not result['pass_']:result['error']='Unexpected grace-control outcome; inspect full records and engine report'
    return result


def run_case(args, grace, out):
    from kafka.admin import KafkaAdminClient, NewTopic
    from confluent_kafka import Producer
    from simulator.revision_source import send_ack
    from rule_engine.rule_engine import build_semantic_event
    tag='rev_'+uuid.uuid4().hex[:12];raw_topic=tag+'_raw';progress_topic=tag+'_progress';changes_topic=tag+'_changes'
    cfg=json.loads((ROOT/'ksqldb/ksql_config.json').read_text());rule_cfg=json.loads((ROOT/'rule_engine/config.json').read_text())
    report=dict(pass_=False,scope='REAL_ISOLATED_KAFKA_KSQL_NEGATIVE_CONTROL_LOCAL_CONFIRMED_ENGINE_NO_DOWNSTREAM_WRITES',run_id=tag,grace_sec=grace,raw=[],changes=[],markers=[],source_order_ms=[0,60000,5000,90000],late_offset=2)
    write_json_atomic(out,report)
    admin=reader=None;query=None;key=b'user_1'
    try:
        admin=KafkaAdminClient(bootstrap_servers=args.bootstrap)
        assert not {raw_topic,progress_topic,changes_topic}&set(admin.list_topics())
        admin.create_topics([NewTopic(name,1,1,topic_configs={'cleanup.policy':'delete'}) for name in (raw_topic,progress_topic)])
        admin.close();admin=None
        report['cep']=deploy_revision(cfg,tag,args.ksql_url,'continuous',grace);query=report['cep']['query_id'];write_json_atomic(out,report)
        assert re.fullmatch('CTAS_'+tag.upper()+r'_T_\d+',query)
        deadline=time.monotonic()+90
        while time.monotonic()<deadline:
            show=http_post_json(args.ksql_url.rstrip('/')+'/ksql',{'ksql':'SHOW QUERIES;','streamsProperties':{}})
            if any(q.get('id')==query and q.get('state')=='RUNNING' for b in show for q in b.get('queries',[])):break
            time.sleep(1)
        else:raise TimeoutError('Probe query not running')
        reader=make_reader(args.bootstrap);assert broker_bounds(reader,[changes_topic],timeout=30)[changes_topic]==(0,0)
        reader.assign([topic_partition(changes_topic,0)])
        producer=Producer({'bootstrap.servers':args.bootstrap,'acks':'all','enable.idempotence':True,'message.timeout.ms':12000})
        epoch=(time.time_ns()//1000000-120000)//5000*5000;report['event_time_epoch_ms']=epoch;prefix='';latest={}
        def append(logical_step,delta,stress,receptivity):
            nonlocal prefix
            seq=len(report['raw']);e=dict(event_id=f'{tag}:{logical_step}',run_id=tag,user_id='user_1',source_seq=seq,timestamp=epoch+delta,sent_at_ms=time.time_ns()//1000000,
                scenario_onset_ms=epoch,event_type='ema_state',logical_step=logical_step,logical_minutes_per_step=5.0,craving=2.,stress=stress,motivation=8.,self_efficacy=8.,strategy_use=3,receptivity=receptivity,is_moving=0,in_meeting=0,location_type='home',scenario='stress_rising')
            data=canonical(e);off=send_ack(producer,raw_topic,key,data);assert off==seq
            prefix=source_prefix_next(prefix,off,key,data);report['raw'].append({'offset':off,'value':e,'ack_epoch_ms':time.time_ns()//1000000});write_json_atomic(out,report)
        def poll_once(wait):
            m=reader.poll(wait)
            if m is None:return False
            if m.error():raise RuntimeError(str(m.error()))
            assert (m.topic(),m.partition(),m.offset())==(changes_topic,0,len(report['changes']))
            v=parse_message(m.key(),m.value(),is_ksql=True);assert v and v['run_id']==tag
            report['changes'].append({'offset':m.offset(),'value':v});latest[(v['run_id'],v['user_id'],v['window_start_ms'],v['window_end_ms'])]=v
            return True
        def wait_for(expected):
            end=time.monotonic()+90
            while time.monotonic()<end:
                poll_once(.3)
                if not compare_windows(expected,{k:latest[k] for k in expected if k in latest}):return
            raise TimeoutError('Expected probe barrier/window output missing')
        append(0,0,8.,1);append(2,60000,9.,1)
        first=expected_windows([(0,r['offset'],r['value']) for r in report['raw']]);wait_for(first)
        # At this point the actual CEP output proves it processed the high timestamp.
        append(1,5000,8.5,0);append(3,90000,7.,1)
        full=expected_windows([(0,r['offset'],r['value']) for r in report['raw']]);barrier=set(membership_keys(report['raw'][-1]['value'],25000,5000));wait_for({k:full[k] for k in barrier})
        # Wait for stable end offsets after barrier output; then independently
        # read the final snapshot from offset zero, not just this poll buffer.
        quiet=time.monotonic()+2;limit=time.monotonic()+30
        while time.monotonic()<quiet and time.monotonic()<limit:
            if poll_once(.2):quiet=time.monotonic()+2
        if time.monotonic()>=limit:raise TimeoutError('Probe output did not become quiet')
        assert broker_bounds(reader,[changes_topic])[changes_topic]==(0,len(report['changes']))
        marker=progress_marker(tag,'user_1',len(report['raw']),prefix,None,epoch+90000+25000+grace*1000+1,True,time.time_ns()//1000000)
        assert send_ack(producer,progress_topic,key,canonical(marker))==0
        report['markers']=[{'offset':0,'value':marker}]
        reader.unassign()
        def check(m,r):assert m.key()==key and m.value()==canonical(r['value'])
        read_exact(reader,raw_topic,report['raw'],parse=lambda k,v:json.loads(v),check=check)
        read_exact(reader,progress_topic,report['markers'],parse=lambda k,v:json.loads(v),check=check)
        read_exact(reader,changes_topic,report['changes'],parse=lambda k,v:parse_message(k,v,is_ksql=True))
        report['broker_bounds']={k:list(v) for k,v in broker_bounds(reader,[raw_topic,progress_topic,changes_topic]).items()}
        report['assessment']=assess(tag,grace,report['raw'],marker,report['changes'],rule_cfg,build_semantic_event)
        assert report['assessment']['pass_'],report['assessment'].get('error')
        report['pass_']=True
    except BaseException as e:
        report['error']=repr(e);raise
    finally:
        if query and re.fullmatch('CTAS_'+tag.upper()+r'_T_\d+',query):
            try:
                response=http_post_json(args.ksql_url.rstrip('/')+'/ksql',{'ksql':'TERMINATE '+query+';','streamsProperties':{}})
                if not isinstance(response,list) or any(x.get('commandStatus',{}).get('status') not in ('SUCCESS','QUEUED') for x in response):raise RuntimeError(repr(response))
                report['query_termination_response']=response
            except Exception as e:report['cleanup_error']=repr(e);report['pass_']=False
        if reader:reader.close()
        if admin:admin.close()
        write_json_atomic(out,report)
    assert report['pass_'], 'Probe cleanup failed'
    print('REVISION_DISORDER_PROBE_PASS',grace,report['assessment']['missing_window_memberships'],report['assessment']['engine_complete'],flush=True)
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--execute',action='store_true');p.add_argument('--out',type=Path,required=True);p.add_argument('--bootstrap',default='localhost:9092');p.add_argument('--ksql-url',default='http://localhost:8088');a=p.parse_args()
    if not __debug__:p.error('Run without -O')
    if not a.execute:return print('PLAN: isolated 5s/65s grace negative and positive controls; no downstream writes')
    a.out.mkdir(parents=True,exist_ok=False)
    summary=dict(pass_=False,scope='REAL_ISOLATED_CEP_AND_LOCAL_RELEASE_CONTRACT_NOT_FULL_BACKEND',git_head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip(),source_hashes={p:hashlib.sha256((ROOT/p).read_bytes()).hexdigest() for p in ('experiments/revision_disorder_probe.py','rule_engine/confirmed_pipeline.py','rule_engine/window_contract.py','ksqldb/deploy_ksql.py','simulator/revision_source.py')},cases=[])
    try:
        for g in (5,65):
            r=run_case(a,g,a.out/f'grace_{g}.json');summary['cases'].append(dict(grace_sec=g,missing_window_memberships=r['assessment']['missing_window_memberships'],engine_complete=r['assessment']['engine_complete'],local_semantic_count=r['assessment']['local_semantic_count']))
        summary['pass_']=True
    finally:write_json_atomic(a.out/'summary.json',summary)
    print('REVISION_DISORDER_NEGATIVE_AND_POSITIVE_CONTROLS_PASS',flush=True)

if __name__=='__main__':main()
