#!/usr/bin/env python3
"""One actual raw-to-backend run, fresh Kafka topics, tracked service modules.
Small correctness/coverage workload, NOT a capacity or clinical experiment.
"""
import argparse
import hashlib
import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import time
import uuid
from collections import Counter, defaultdict

ROOT=pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from revision_runtime import register_events, write_json_atomic, read_registry, fingerprint
from ksqldb.deploy_ksql import build_revision_sql, deploy_revision, http_post_json
from revision_downstream_smoke import PATHS as DOWN_PATHS, MODULES as DOWN_MODULES, reconcile
from simulator.revision_source import schedule
from rule_engine.window_contract import expected_windows, compare_windows
from revision_broker_readback import make_reader, broker_bounds
from llm_reasoner.scheduler_policy import Policy, POLICIES, ROUTING_MODES, RATE_MODES, DENIAL_MODES
from revision_eval_metrics import metrics, sample_processes, first_seen_comparison

PATHS={**DOWN_PATHS,'upstream':'rule_engine/rule_engine.py','source':'simulator/event_generator.py'}
MODULES={**DOWN_MODULES,'upstream':'rule_engine.rule_engine','source':'simulator.event_generator'}
SUPPORT=['revision_runtime.py','rule_engine/confirmed_pipeline.py','rule_engine/window_contract.py',
         'rule_engine/state_store.py','rule_engine/rules.py','rule_engine/config.json',
         'simulator/revision_source.py','ksqldb/deploy_ksql.py','ksqldb/ksql_config.json',
         'experiments/revision_integrated_run.py','experiments/revision_downstream_smoke.py',
         'experiments/revision_broker_readback.py','experiments/revision_eval_metrics.py','llm_reasoner/scheduler_policy.py']
MODEL_SPEC={'fast':('http://localhost:11435','granite3-moe:1b','d84e1e38ee39effcc54c07565057c041992325c1aca40afe5e503d3c6d1370fb'),
            'full':('http://localhost:11434','llama3.2:3b','a80c4f17acd55265feec403c7aef86be0c25983ab279d83f3bcd3abbcb5b8b72')}

def sha(path): return hashlib.sha256(path.read_bytes()).hexdigest()

def configs(a,tag,work,topics):
    base=dict(BOOTSTRAP=a.bootstrap,REVISION_RUN_TAG=tag,REVISION_WORK_DIR=str(work),PYTHONUNBUFFERED='1',PYTHONOPTIMIZE='0',
              P2_DOWNSTREAM_AUDIT=topics['downstream'])
    c={
      'scheduler':dict(IN_TOPIC=topics['input'],OUT_REQUEST_TOPIC=topics['full'],OUT_FAST_REQUEST_TOPIC=topics['fast'],OUT_REASONING_TOPIC=topics['reasoning'],OUT_DROPPED_TOPIC=topics['dropped'],P2_AUDIT_TOPIC=topics['audit'],P2_REPLAY_ALLOWLIST=str(work/'allow.json'),SCHEDULER_VERSION='v4_scored',MAX_LLM_REQUESTS_PER_SEC='3',MAX_FAST_LLM_REQUESTS_PER_SEC='4',MAX_PENDING='256',MAX_PENDING_PER_USER='5',COALESCE_SEC='0.1',USER_COOLDOWN_SEC='1',DROP_LOW_ALWAYS='true',DROP_MEDIUM_WHEN_PENDING_GE='64',ENABLE_PRIORITY_FILTER='true',ENABLE_USER_COOLDOWN='true',ENABLE_DROPPED_TOPIC='true',DISABLE_LOAD_CONTROL='false',FORCE_ROUTE='',REVISION_REQUIRE_EMPTY_START='1'),
      'fast':dict(IN_TOPIC=topics['fast'],OUT_TOPIC=topics['reasoning'],MODEL=MODEL_SPEC['fast'][1],OLLAMA_URL=MODEL_SPEC['fast'][0]+'/api/generate',OLLAMA_TAGS_URL=MODEL_SPEC['fast'][0]+'/api/tags',MAX_WORKERS='3',MAX_INFLIGHT='6',MAX_REQUEST_AGE_MS='4000',CONNECT_TIMEOUT_SEC='1',READ_TIMEOUT_SEC='8',TIMEOUT_SEC='8',OLLAMA_NUM_CTX='256',OLLAMA_NUM_PREDICT='32',OLLAMA_TEMPERATURE='0.0',OLLAMA_KEEP_ALIVE='10m',PROMPT_VERSION='fast-v1-minimal',SCHEMA_VERSION='v2',OLLAMA_WAIT_RETRIES='30',OLLAMA_WAIT_SEC='2'),
      'full':dict(IN_TOPIC=topics['full'],OUT_TOPIC=topics['reasoning'],MODEL=MODEL_SPEC['full'][1],OLLAMA_URL=MODEL_SPEC['full'][0]+'/api/chat',OLLAMA_TAGS_URL=MODEL_SPEC['full'][0]+'/api/tags',MAX_WORKERS='2',MAX_INFLIGHT='4',MAX_REQUEST_AGE_MS='5000',CONNECT_TIMEOUT_SEC='2',READ_TIMEOUT_SEC='15',TIMEOUT_SEC='60',OLLAMA_NUM_PREDICT='100',OLLAMA_TEMPERATURE='0.0',PROMPT_VERSION='v5-compact-decision-only',SCHEMA_VERSION='v4',OLLAMA_WAIT_RETRIES='30',OLLAMA_WAIT_SEC='2'),
      'intervention':dict(IN_TOPIC=topics['reasoning'],OUT_TOPIC=topics['intervention'],STATE_FILE=str(work/'state.json')),
      'upstream':dict(REVISION_USERS=str(a.users),REVISION_PUBLICATION_POLICY=a.publication_policy),
      'source':dict(REVISION_USERS=str(a.users),REVISION_STEPS=str(a.steps),REVISION_INTERVAL_SEC=str(a.interval),REVISION_JITTER_SEC=str(a.jitter),BASE_SEED=str(a.seed),REVISION_OFFSETS='0' if a.synchronized else '1',REVISION_MODE=a.mode,REVISION_FENCE_EVERY=str(a.fence_every),EMA_UPDATE_MINUTES='5',RUN_ID=tag),
    }
    c['scheduler'].update(REVISION_SCHEDULER_POLICY=a.policy,REVISION_ROUTING=a.routing,
                          REVISION_RATE_MODE=a.rate_mode,REVISION_DENIAL=a.denial,
                          REVISION_MAX_WAIT_SEC=str(a.max_wait_sec),
                          REVISION_EVIDENCE_WEIGHT='' if a.evidence_weight is None else str(a.evidence_weight),
                          MAX_LLM_REQUESTS_PER_SEC=str(a.full_rate),MAX_FAST_LLM_REQUESTS_PER_SEC=str(a.fast_rate),
                          FORCE_ROUTE=a.force_route)
    c['source']['REVISION_SOURCE_CLOCK']=a.source_clock
    for r in c: c[r].update(base,GROUP_ID=tag+'_'+r)
    return c


def verify_upstream(source,up,records,registry,users,steps):
    assert source['pass_'] and up['complete'] and not up.get('error'), 'Source/upstream incomplete'
    assert len(source['raw'])==len(up['raw'])==users*steps
    assert [(r['offset'],r['value']) for r in source['raw']]==[(r['offset'],r['value']) for r in up['raw']], 'Raw ACK vs consumed mismatch'
    assert [(r['offset'],r['value']) for r in source['markers']]==[(r['offset'],r['value']) for r in up['markers']], 'Progress ACK vs consumed mismatch'
    assert len(up['fences'])==len(up['markers']) and not any(up['pending_markers'].values())
    assert len([m for m in up['fences'] if m['terminal']])==users
    source_rows=[(0,r['offset'],r['value']) for r in up['raw']]
    expected=expected_windows(source_rows)
    actual={}
    for r in up['changes']:
        v=r['value']; actual[(v['run_id'],v['user_id'],v['window_start_ms'],v['window_end_ms'])]=v
    assert not compare_windows(expected,actual), 'Final actual ksqlDB aggregate mismatch'
    ledger=up['window_ledger']; window_keys=[(r['run_id'],r['user_id'],r['window_start_ms'],r['window_end_ms']) for r in ledger]
    assert len(window_keys)==len(set(window_keys))==len(expected) and set(window_keys)==set(expected)
    assert all(r['event_count']==expected[k]['event_count'] for r,k in zip(ledger,window_keys))
    events=[r['value'] for r in up['generated']]
    assert len(events)==sum(r['outcome']=='MATCH' for r in ledger)
    assert [r['value'] for r in records['input']]==events, 'Semantic publication/readback mismatch'
    assert [r['offset'] for r in records['input']]==[r['ack']['offset'] for r in up['generated']]
    assert all(e['config_sha256']==up['config_sha256'] for e in events)
    assert registry=={e['semantic_event_id']:fingerprint(e) for e in events}, 'Registry mismatch'
    assert {e['semantic_event_id'] for e in events}=={r['semantic_event_id'] for r in ledger if r['outcome']=='MATCH'}
    return events


def verify_audit_links(report):
    by_topic={report['topics'][name]:{r['offset']:r['value'] for r in rows}
              for name,rows in report['records'].items()}
    for r in report['records']['audit']+report['records']['downstream']:
        v=r['value']; assert v['input_partition']==0
        source=by_topic[v['input_topic']][v['input_offset']]
        assert source['semantic_event_id']==v['semantic_event_id'], 'Audit input offset lineage mismatch'
        if 'request_id' in source: assert v.get('request_id')==source['request_id']
    report['audit_offset_lineage_verified']=True


def coverage_summary(report,up,mode,require_paths=True):
    rec={k:[r['value'] for r in v] for k,v in report['records'].items()}
    inputs={r['semantic_event_id']:r for r in report['input']}
    outcomes=defaultdict(Counter)
    for eid,o in report['final_by_id'].items(): outcomes[inputs[eid]['rule_id']][o]+=1
    report['final_by_rule']={k:dict(v) for k,v in outcomes.items()}
    report['dominant_counts']=up['dominant_counts'];report['candidate_counts']=up['candidate_counts']
    report['scheduler_selected_route_counts']=dict(Counter(r.get('selected_route','NOT_ROUTED') for r in rec['audit']))
    report['actual_reasoning_modes']=dict(Counter(r.get('reasoning_mode','UNKNOWN') for r in rec['reasoning']))
    report['latency_rows']=[]
    for v in rec['intervention']:
        e=inputs[v['semantic_event_id']]; t=v['intervention_ts_ms']
        report['latency_rows'].append(dict(semantic_event_id=e['semantic_event_id'],rule_id=e['rule_id'],action=v['action'],confirmation_trigger=e['confirmation_trigger'],
              source_last_sent_to_backend_ms=t-e['source_last_sent_at_ms'],
              source_scenario_onset_to_backend_ms=t-e['source_scenario_onset_ms'],
              source_last_sent_to_confirmation_ms=e['confirmed_at_ms']-e['source_last_sent_at_ms'],
              confirmation_to_backend_ms=t-e['confirmed_at_ms']))
    if mode=='coverage':
        wanted={'R'+str(i) for i in range(9)}
        report['missing_dominant_rules']=sorted(wanted-set(up['dominant_counts']))
        report['missing_candidate_rules']=sorted(wanted-set(up['candidate_counts']))
        report['r0_suppression_observed']=any(inputs[v['semantic_event_id']]['rule_id']=='R0' and v['action']=='SUPPRESS_INTERVENTION' for v in rec['intervention'])
        report['direct_rule_observed']=any(v.get('reasoning_mode')=='rule_based' for v in rec['reasoning'])
        assert not report['missing_dominant_rules'] and not report['missing_candidate_rules'], 'Missing runtime rule coverage; preserve report'
        report['coverage_path_gate_pass']=bool(report['r0_suppression_observed'] and report['direct_rule_observed'] and report['real_fast_success'] and report['real_full_success'])
        if require_paths:
            assert report['r0_suppression_observed'] and report['direct_rule_observed'], 'Missing deterministic path'
            assert report['real_fast_success'] and report['real_full_success'], 'Missing successful actual LLM path; inspect fallback/expiry'


def warmup_models(conf, repetitions):
    """Explicit real, non-study requests before the source starts. No Kafka writes."""
    import requests
    results=[]
    for _ in range(repetitions):
        for role in ('fast','full'):
            c=conf[role];options={'temperature':float(c['OLLAMA_TEMPERATURE']),'num_predict':int(c['OLLAMA_NUM_PREDICT'])}
            if role=='fast': options['num_ctx']=int(c['OLLAMA_NUM_CTX'])
            payload={'model':c['MODEL'],'stream':False,'format':'json','options':options}
            if role=='fast':payload['prompt']='Return only JSON: {"urgency":50,"intervention_type":"none"}'
            else:payload['messages']=[{'role':'user','content':'Return only JSON: {"urgency":50,"decision":"MONITOR","confidence":0.5}'}]
            t=time.monotonic();response=requests.post(c['OLLAMA_URL'],json=payload,timeout=(2,60));response.raise_for_status();body=response.json()
            if body.get('done') is not True:raise RuntimeError('Incomplete model warm-up: '+role)
            results.append({'role':role,'model':c['MODEL'],'elapsed_ms':round((time.monotonic()-t)*1000,3),'load_duration_ns':body.get('load_duration'),'total_duration_ns':body.get('total_duration')})
    return results


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--execute',action='store_true'); ap.add_argument('--bootstrap',default='localhost:9092'); ap.add_argument('--ksql-url',default='http://localhost:8088')
    ap.add_argument('--mode',choices=('coverage','mixed_risk'),default='coverage');ap.add_argument('--users',type=int,default=9)
    ap.add_argument('--steps',type=int,default=12);ap.add_argument('--interval',type=float,default=5.0);ap.add_argument('--jitter',type=float,default=0.1)
    ap.add_argument('--publication-policy',choices=('all_matched_windows','state_change_ttl'),default='all_matched_windows');
    ap.add_argument('--seed',type=int,default=42);ap.add_argument('--synchronized',action='store_true');ap.add_argument('--fence-every',type=int,default=1)
    ap.add_argument('--timeout',type=int,default=120,help='drain timeout after source process exits')
    ap.add_argument('--policy',choices=POLICIES,default='hybrid');ap.add_argument('--routing',choices=ROUTING_MODES,default='dynamic')
    ap.add_argument('--rate-mode',choices=RATE_MODES,default='rolling');ap.add_argument('--denial',choices=DENIAL_MODES,default='drop')
    ap.add_argument('--full-rate',type=int,default=3);ap.add_argument('--fast-rate',type=int,default=4)
    ap.add_argument('--max-wait-sec',type=float,default=3);ap.add_argument('--evidence-weight',type=float)
    ap.add_argument('--force-route',choices=('','rule_based','fast_llm','llm'),default='')
    ap.add_argument('--source-clock',choices=('emission','planned'),default='emission')
    ap.add_argument('--warmup',type=int,default=0,help='real non-study model calls per model before source start')
    ap.add_argument('--evaluation',action='store_true',help='retain all valid outcomes including fallback or missing LLM path instead of requiring a successful path')
    a=ap.parse_args()
    Policy(a.policy,a.routing,a.rate_mode,a.denial,a.max_wait_sec,a.evidence_weight)
    if not 1<=a.full_rate<=100 or not 1<=a.fast_rate<=100 or not 0<=a.warmup<=3:ap.error('Invalid rate/warmup')
    if not __debug__: ap.error('Verification requires assertions enabled')
    if a.mode=='coverage' and a.users%9!=0: ap.error('coverage requires a multiple of 9 users')
    if not 1<=a.users<=20 or not 1<=a.steps<=60 or a.interval<1 or a.fence_every<1 or a.timeout<15:
        ap.error('Revision 02 small correctness-run bounds; not a scaling runner')
    plan=schedule(a.users,a.steps,a.interval,a.jitter,a.seed,not a.synchronized)
    hashes={p:sha(ROOT/p) for p in sorted(set(PATHS.values())|set(SUPPORT))}
    for p in hashes:
        if p.endswith('.py'): compile((ROOT/p).read_bytes(),p,'exec')
    cfg=json.loads((ROOT/'ksqldb/ksql_config.json').read_text());build_revision_sql(cfg,'rev_'+'0'*12)
    print('PLAN: actual source -> Kafka/ksqlDB -> confirmed rule engine -> real scheduler/fast/full/intervention; isolated topics',flush=True)
    print('WORKLOAD',json.dumps(dict(mode=a.mode,users=a.users,steps=a.steps,raw=len(plan),planned_span_sec=round(plan[-1][0],3),seed=a.seed)),flush=True)
    print('POLICY',json.dumps(dict(policy=a.policy,routing=a.routing,rate_mode=a.rate_mode,denial=a.denial,full_rate=a.full_rate,fast_rate=a.fast_rate,evidence_weight=a.evidence_weight,source_clock=a.source_clock,warmup=a.warmup)),flush=True)
    if not a.execute:return
    from kafka import KafkaConsumer, TopicPartition
    from kafka.admin import KafkaAdminClient, NewTopic
    import requests
    tag='rev_'+uuid.uuid4().hex[:12]; work=ROOT/'runs'/tag;work.mkdir(parents=True)
    topics={k:tag+'_'+k for k in ('raw','progress','changes','input','full','fast','reasoning','dropped','audit','downstream','intervention')}
    conf=configs(a,tag,work,topics);register_events(work/'allow.json',[])
    report=dict(pass_=False,scope='LIVE_INTERLEAVED_RAW_TO_BACKEND_EVALUATION' if a.evaluation else 'LIVE_INTERLEAVED_RAW_TO_BACKEND_CORRECTNESS',run_id=tag,topics=topics,configs=conf,
                source_hashes=hashes,workload=vars(a),records={k:[] for k in topics if k not in ('raw','progress','changes')})
    report['pass']=False;report.pop('pass_');report['git_head']=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True).strip()
    report['git_diff_sha256']=hashlib.sha256(subprocess.check_output(['git','diff','HEAD'],cwd=ROOT)).hexdigest()
    report['git_status']=subprocess.check_output(['git','status','--short'],cwd=ROOT,text=True)
    path=work/'report.json';write_json_atomic(path,report);print('REPORT',path,flush=True)
    procs={}; reader=admin=watermark_reader=None; tps=[]; query=None
    def start(r):
        with (work/(r+'.log')).open('w') as log:
            procs[r]=subprocess.Popen([sys.executable,'-u','-m',MODULES[r]],cwd=ROOT,env={**os.environ,**conf[r]},stdout=log,stderr=subprocess.STDOUT)
    def alive():
        for r,p in procs.items():
            rc=p.poll()
            if rc is not None and not (r=='source' and rc==0):raise RuntimeError(f'{r} exited early: {rc}')
    def ready(roles, marker, timeout=90):
        end=time.monotonic()+timeout
        while not all(marker in (work/(r+'.log')).read_text() for r in roles):
            alive()
            if time.monotonic()>end:raise TimeoutError('Readiness timeout: '+str(roles))
            time.sleep(.2)
    def read_outputs():
        for tp,msgs in reader.poll(timeout_ms=300).items():
            key=tp.topic.removeprefix(tag+'_'); rr=report['records'][key]
            for m in msgs:
                if m.offset!=len(rr) or m.partition!=0: raise ValueError('Output offset discontinuity')
                rr.append({'offset':m.offset,'partition':m.partition,'value':m.value})
    def stop(r):
        if r not in procs:return
        p=procs[r]
        if p.poll() is None:p.send_signal(signal.SIGINT)
        try:p.wait(timeout=20)
        except subprocess.TimeoutExpired:p.kill();p.wait();report.setdefault('forced_stops',[]).append(r)
    def terminate_query():
        nonlocal query
        if query is None:return
        if not re.fullmatch('CTAS_'+tag.upper()+r'_T_\d+',query):raise ValueError('Refusing to terminate unexpected query ID '+query)
        resp=http_post_json(a.ksql_url.rstrip('/')+'/ksql',{'ksql':'TERMINATE '+query+';','streamsProperties':{}})
        if not isinstance(resp,list) or any(x.get('commandStatus',{}).get('status') not in ('SUCCESS','QUEUED') for x in resp):
            raise RuntimeError('Query termination failed: '+repr(resp))
        report['query_termination_response']=resp;query=None
    try:
        report['model_tags']={}
        for role,(url,model,digest) in MODEL_SPEC.items():
            response=requests.get(url+'/api/tags',timeout=5);response.raise_for_status();models=response.json()['models']
            assert any(m['name']==model and m['digest']==digest for m in models),role+' model digest mismatch'
            report['model_tags'][role]=models
        admin=KafkaAdminClient(bootstrap_servers=a.bootstrap)
        if set(topics.values()) & set(admin.list_topics()):raise RuntimeError('Topic collision')
        admin.create_topics([NewTopic(name,1,1,topic_configs={'cleanup.policy':'delete'}) for k,name in topics.items() if k!='changes'])
        admin.close();admin=None
        report['cep']=deploy_revision(cfg,tag,a.ksql_url);query=report['cep']['query_id'];write_json_atomic(path,report)
        end=time.monotonic()+90
        while True:
            show=http_post_json(a.ksql_url.rstrip('/')+'/ksql',{'ksql':'SHOW QUERIES;','streamsProperties':{}})
            if any(q.get('id')==query and q.get('state')=='RUNNING' for b in show for q in b.get('queries',[])):break
            if time.monotonic()>end:raise TimeoutError('ksql query startup timeout')
            time.sleep(1)
        reader=KafkaConsumer(bootstrap_servers=a.bootstrap,group_id=None,enable_auto_commit=False,value_deserializer=json.loads)
        tps=[TopicPartition(name,0) for k,name in topics.items() if k in report['records']]
        reader.assign(tps);reader.seek_to_beginning(*tps)
        if any(v!=0 for v in reader.beginning_offsets(tps).values()):raise RuntimeError('Truncated output topic')
        for r in ('fast','full','intervention'):start(r)
        ready(('fast','full','intervention'),'P2_CONSUMER_READY')
        start('scheduler');ready(('scheduler',),'REVISION_SCHEDULER_READY')
        start('upstream');ready(('upstream',),'REVISION_UPSTREAM_READY')
        report['warmup']=warmup_models(conf,a.warmup)
        report['resource_samples']=[];last_resource_sample=0
        report['source_start_epoch_ms']=time.time_ns()//1000000
        active_start=time.monotonic()
        start('source');print('LIVE_SOURCE_STARTED',tag,flush=True)
        absolute_deadline=time.monotonic()+plan[-1][0]+a.timeout+90;drain_deadline=None;quiet=None;last_progress=0
        while time.monotonic()<absolute_deadline:
            alive();read_outputs()
            if time.monotonic()-last_resource_sample>=1:
                report['resource_samples'].append(sample_processes(procs));last_resource_sample=time.monotonic()
            rr=report['records']; n=len(rr['input']); d=sum(x['value']['outcome']=='DISPATCHED' for x in rr['audit']);ra=sum(x['value']['outcome']!='BACKEND_ACTION_COMPLETED' for x in rr['downstream']);ia=len(rr['downstream'])-ra
            if procs['source'].poll()==0 and drain_deadline is None:drain_deadline=time.monotonic()+a.timeout
            if drain_deadline and time.monotonic()>drain_deadline:raise TimeoutError('Post-source drain timeout')
            upstream_done='REVISION_UPSTREAM_COMPLETE' in (work/'upstream.log').read_text()
            if drain_deadline and upstream_done and n==len(rr['audit']) and ra==d and ia==len(rr['reasoning'])==len(rr['intervention']):
                if quiet is None:quiet=time.monotonic()
                if time.monotonic()-quiet>2:break
            else:quiet=None
            if time.monotonic()-last_progress>10:
                print('PROGRESS',dict(input=n,audit=len(rr['audit']),requests=d,backend=ia,source_done=drain_deadline is not None,upstream_done=upstream_done),flush=True)
                write_json_atomic(path,report);last_progress=time.monotonic()
        else:raise TimeoutError('Integrated run timeout')
        # Stop only this run's CEP query, then verify every upstream partition has
        # actually been consumed. A quiet period alone does not certify windows.
        report['run_active_ms']=round((time.monotonic()-active_start)*1000,3)
        report['resource_samples'].append(sample_processes(procs))
        terminate_query()
        upstream_tps=[TopicPartition(topics[k],0) for k in ('raw','progress','changes')]
        watermark_reader=make_reader(a.bootstrap)
        end=time.monotonic()+30
        while True:
            alive();read_outputs();up=json.loads((work/'upstream.json').read_text())
            bounds=broker_bounds(watermark_reader,[tp.topic for tp in upstream_tps+tps],timeout=max(.1,end-time.monotonic()))
            if (all(bounds[tp.topic]==(0,len(up[k])) for tp,k in zip(upstream_tps,('raw','markers','changes')))
                    and all(bounds[tp.topic]==(0,len(report['records'][tp.topic.removeprefix(tag+'_')])) for tp in tps)):
                report['broker_watermarks']={k:list(v) for k,v in bounds.items()};break
            if time.monotonic()>end:raise TimeoutError('Kafka readback did not drain')
            time.sleep(.2)
        stop('upstream');up=json.loads((work/'upstream.json').read_text());source=json.loads((work/'source.json').read_text())
        report['upstream_counts']={k:len(up[k]) for k in ('raw','markers','changes','fences','window_ledger','generated')}
        report['publication_policy']=up['publication_policy'];report['window_outcomes']=up['window_outcomes'];report['input']=verify_upstream(source,up,report['records'],read_registry(work/'allow.json'),a.users,a.steps)
        report['upstream_verified']=True
        marker_acks={r['value']['marker_id']:r['ack_epoch_ms'] for r in source['markers']}
        report['progress_latencies']=[{**r,'marker_ack_to_verified_ms':r['verified_at_ms']-marker_acks[r['marker_id']]} for r in up['fences']]
        reconcile(report,require_replay=False);verify_audit_links(report);coverage_summary(report,up,a.mode,require_paths=not a.evaluation)
        report['evaluation_metrics']=metrics(report,source,up)
        report['window_counterfactual']=first_seen_comparison(up,json.loads((ROOT/'rule_engine/config.json').read_text()))
        report['resource_scope']='RUNNER_OWNED_PYTHON_PROCESSES_ONLY; EXCLUDES EXTERNAL KAFKA, KSQLDB, OLLAMA/GPU'
        report['evaluation_metrics']['backend_actions_per_active_sec']=len(report['records']['intervention'])/(report['run_active_ms']/1000)
        assert hashes=={p:sha(ROOT/p) for p in hashes},'Service source changed during run'
        report['pass']=True
    except BaseException as e:
        report['pass']=False;report['error']=repr(e);raise
    finally:
        for r in ('source','upstream','scheduler','fast','full','intervention'):stop(r)
        if query:
            try:terminate_query()
            except Exception as e:report['query_cleanup_error']=repr(e)
        for obj in (reader,admin,watermark_reader):
            if obj:
                try:obj.close()
                except Exception:pass
        # Failure evidence must be retained, including all partial upstream records.
        if report.get('forced_stops') and report['pass']:
            report['pass']=False;report['error']='Forced service shutdown; inspect logs'
        write_json_atomic(path,report);print('REPORT',path,flush=True)
    if not report['pass']:raise RuntimeError(report.get('error','Integrated run failed'))
    print('REVISION_INTEGRATED_PASS',report['dominant_counts'],report['final_outcomes'],report['reasoner_outcomes'],flush=True)

if __name__=='__main__':main()
