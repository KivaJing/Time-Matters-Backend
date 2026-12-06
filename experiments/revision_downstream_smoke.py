#!/usr/bin/env python3
"""Regression smoke: run tracked revision services on isolated topics.
The input is the audited historical T02a Case B report, NOT a new raw-to-action run.
No code generation, no baseline-topic writes, no automatic topic deletion.
"""
import argparse, base64, hashlib, json, os, pathlib, signal, subprocess, sys, time, uuid
from collections import Counter
ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from revision_runtime import register_events, audit_id, SEMANTIC_GUARD_VERSION, SEMANTIC_CATEGORIES
PATHS = {'scheduler': 'llm_reasoner/reasoning_scheduler.py', 'fast': 'llm_reasoner/fast_llm_reasoner.py',
         'full': 'llm_reasoner/llm_reasoner.py', 'intervention': 'intervention/intervention_engine.py'}
MODULES = {r: p.removesuffix('.py').replace('/', '.') for r, p in PATHS.items()}

REPORT_HASH = '84f48e113f3ead2b559a8b37aab6aac39f5148ef1cbbed0b150b8b1e152738f2'
FIELDS = ('semantic_event_id','source_window_id','fence_marker_id','source_prefix_sha256','run_id','user_id')
def sha(b): return hashlib.sha256(b).hexdigest()
def canon(x): return json.dumps(x, sort_keys=True, separators=(',',':'), ensure_ascii=False).encode()
def load_report(path):
    b=path.read_bytes()
    if sha(b)!=REPORT_HASH: raise ValueError('Unexpected report hash; use audited Case B')
    d=json.loads(b); events=[]
    for r in d['fences'][-1]['publication']['snapshot']['records_base64']:
        e=json.loads(base64.b64decode(r[3])); assert e['semantic_status']=='CONFIRMED' and e['scheduler_eligible'] is False
        assert all(e.get(k) for k in FIELDS)
        e['scheduler_eligible']=True; e['admission_scope']='P2_T03_AUTHORIZED_ARCHIVE_REPLAY'
        events.append(e)
    assert len(events)==len({e['semantic_event_id'] for e in events})==7
    return events

def reconcile(report, require_replay=True):
    records={k:[r['value'] for r in v] for k,v in report['records'].items()}
    expected={e['semantic_event_id']:e for e in report['input']}
    def index(rows,key):
        d={x[key]:x for x in rows}
        if len(d)!=len(rows): raise ValueError('duplicate '+key)
        return d
    audit=index(records['audit'],'semantic_event_id')
    assert set(audit)==set(expected),'scheduler accounting mismatch'
    for k in ('audit','fast','full','reasoning','dropped','downstream','intervention'):
        for v in records[k]:
            assert all(v.get(f)==expected[v['semantic_event_id']][f] for f in FIELDS), 'lineage mismatch '+k
    reason=index(records['reasoning'],'semantic_event_id'); actions=index(records['intervention'],'semantic_event_id')
    r_a=index([x for x in records['downstream'] if x['outcome']!='BACKEND_ACTION_COMPLETED'],'semantic_event_id')
    i_a=index([x for x in records['downstream'] if x['outcome']=='BACKEND_ACTION_COMPLETED'],'semantic_event_id')
    req=index(records['fast']+records['full'],'semantic_event_id'); drops=index(records['dropped'],'semantic_event_id')
    assert set(req)=={e for e,x in audit.items() if x['outcome']=='DISPATCHED'}
    assert set(drops)=={e for e,x in audit.items() if x['outcome']=='DROPPED'}
    assert set(r_a)==set(req)
    assert set(actions)==set(reason)==set(i_a)
    final={}
    for e,x in audit.items():
        o=x['outcome']
        if o=='COALESCED': assert x['replaced_by_event_id'] in expected and x['replaced_by_event_id']!=e
        if o=='DISPATCHED':
            assert req[e]['request_id']==x['request_id']==r_a[e]['request_id']
            o=r_a[e]['outcome']
        if o in ('RULE_COMPLETED','REASONING_COMPLETED','REASONING_FALLBACK'):
            assert e in reason and reason[e]['reasoning_event_id']==actions[e]['reasoning_event_id']==i_a[e]['reasoning_event_id']
            assert actions[e]['intervention_event_id']==i_a[e]['intervention_event_id']
            if e in req: assert reason[e]['request_id']==actions[e]['request_id']==req[e]['request_id']
            o='BACKEND_ACTION_COMPLETED'
        else: assert e not in reason
        final[e]=o
    if require_replay:
        r0=next(e for e,x in expected.items() if x['rule_id']=='R0')
        assert actions[r0]['action']=='SUPPRESS_INTERVENTION'
        assert any(expected[e]['rule_id']=='R2' for e in actions)
        assert records['fast'] and not records['full']
    assert not any(x['outcome']=='REJECTED' for x in audit.values())
    report['final_outcomes']=dict(Counter(final.values())); report['final_by_id']=final
    report['reasoner_outcomes']=dict(Counter(x['outcome'] for x in r_a.values()))
    report['actions']=dict(Counter(x['action'] for x in actions.values()))
    report['real_fast_success']=any(r_a[x['semantic_event_id']]['outcome']=='REASONING_COMPLETED' for x in records['fast'])
    report['real_full_success']=any(r_a[x['semantic_event_id']]['outcome']=='REASONING_COMPLETED' for x in records['full'])
    report['accounting_pass']=True
    if require_replay:
        assert report['real_fast_success'], 'Accounting passed, but no successful Fast LLM result (inspect fallback/expiry)'
    model_results = [x for x in records['reasoning'] if x['semantic_event_id'] in req]
    guard_counts = Counter()
    for x in model_results:
        m = x['model_output_audit']
        assert isinstance(m['parse_success'], bool) and isinstance(m['raw_schema_valid'], bool)
        assert m == r_a[x['semantic_event_id']]['model_output_audit']
        assert m['fallback_used'] == (r_a[x['semantic_event_id']]['outcome'] == 'REASONING_FALLBACK')
        g = m['semantic_guard']
        assert g['version'] == SEMANTIC_GUARD_VERSION
        assert all(x[k] == v for k,v in g['after'].items())
        assert g['changed'] == (g['before'] != g['after'])
        if x['decision'] == 'INTERVENE':
            assert x['urgency'] >= 60
            assert {c.strip() for c in x['intervention_type'].split(',')} <= set(SEMANTIC_CATEGORIES.get(x['semantic_type'], ()))
        else:
            assert x['intervention_type'] == 'none'
        guard_counts.update(g['reasons'])
        if g['changed']: guard_counts['changed_outputs'] += 1
        if not m['fallback_used']:
            assert isinstance(m['raw_model_response'], str) and m['parse_success']
    for e, v in actions.items():
        assert v['intervention_type'] == reason[e]['intervention_type']
        if v['action'] == 'SEND_COPING_MESSAGE':
            categories = {c.strip() for c in v['intervention_type'].split(',')}
            assert categories <= set(SEMANTIC_CATEGORIES.get(expected[e]['semantic_type'], ()))
            assert v['message']
    report['semantic_guard_version'] = SEMANTIC_GUARD_VERSION
    report['semantic_guard_counts'] = dict(guard_counts)
    all_audits = records['audit'] + records['downstream']
    assert len({x['audit_event_id'] for x in all_audits}) == len(all_audits)
    for x in all_audits:
        assert x['audit_event_id'] == audit_id(x['input_topic'], x['input_partition'], x['input_offset'], x['outcome'])
    report['raw_model_schema_valid_count'] = sum(x['model_output_audit']['raw_schema_valid'] for x in model_results)
    report['model_output_count'] = len(model_results)
    report['pass']=True


def main():
    p=argparse.ArgumentParser(); p.add_argument('--execute',action='store_true'); p.add_argument('--bootstrap',default='localhost:9092'); p.add_argument('--timeout',type=int,default=90); p.add_argument('--report',type=pathlib.Path,required=True); a=p.parse_args()
    if not __debug__: raise RuntimeError('Run without -O: verification uses assertions')
    events=load_report(a.report)
    sources={r:(ROOT/f).read_bytes() for r,f in PATHS.items()}
    for r, source in sources.items(): compile(source, PATHS[r], 'exec')
    print('TRACKED_SOURCE_HASHES', json.dumps({r:sha(s) for r,s in sources.items()}, sort_keys=True), flush=True)
    print('PLAN: seven historical semantic inputs; run tracked service modules; full reasoner compile only; isolated topics; no source generation',flush=True)
    if not a.execute:return
    from kafka import KafkaConsumer,KafkaProducer,TopicPartition
    from kafka.admin import KafkaAdminClient,NewTopic
    tag='rev_'+uuid.uuid4().hex[:12]; work=ROOT/'runs'/tag; work.mkdir(parents=True)
    topics={k:tag+'_'+k for k in ('input','full','fast','reasoning','dropped','audit','downstream','intervention')}
    base=dict(BOOTSTRAP=a.bootstrap,P2_DOWNSTREAM_AUDIT=topics['downstream'],PYTHONUNBUFFERED='1',PYTHONOPTIMIZE='0',REVISION_RUN_TAG=tag,REVISION_WORK_DIR=str(work))
    configs={
      'scheduler':dict(IN_TOPIC=topics['input'],OUT_REQUEST_TOPIC=topics['full'],OUT_FAST_REQUEST_TOPIC=topics['fast'],OUT_REASONING_TOPIC=topics['reasoning'],OUT_DROPPED_TOPIC=topics['dropped'],P2_AUDIT_TOPIC=topics['audit'],P2_REPLAY_ALLOWLIST=str(work/'allow.json'),SCHEDULER_VERSION='v4_scored',MAX_LLM_REQUESTS_PER_SEC='3',MAX_FAST_LLM_REQUESTS_PER_SEC='4',MAX_PENDING='256',MAX_PENDING_PER_USER='5',COALESCE_SEC='0.1',USER_COOLDOWN_SEC='1',DROP_LOW_ALWAYS='true',DROP_MEDIUM_WHEN_PENDING_GE='64',ENABLE_PRIORITY_FILTER='true',ENABLE_USER_COOLDOWN='true',ENABLE_DROPPED_TOPIC='true',DISABLE_LOAD_CONTROL='false',FORCE_ROUTE=''),
      'fast':dict(IN_TOPIC=topics['fast'],OUT_TOPIC=topics['reasoning'],MODEL='granite3-moe:1b',OLLAMA_URL='http://localhost:11435/api/generate',OLLAMA_TAGS_URL='http://localhost:11435/api/tags',MAX_WORKERS='3',MAX_INFLIGHT='6',MAX_REQUEST_AGE_MS='4000',CONNECT_TIMEOUT_SEC='1',READ_TIMEOUT_SEC='8',TIMEOUT_SEC='8',OLLAMA_NUM_CTX='256',OLLAMA_NUM_PREDICT='32',OLLAMA_TEMPERATURE='0.0',OLLAMA_KEEP_ALIVE='10m',PROMPT_VERSION='fast-v1-minimal',SCHEMA_VERSION='v2',OLLAMA_WAIT_RETRIES='30',OLLAMA_WAIT_SEC='2'),
      'intervention':dict(IN_TOPIC=topics['reasoning'],OUT_TOPIC=topics['intervention'],STATE_FILE=str(work/'state.json'))}
    for role,c in configs.items(): c.update(base,GROUP_ID=tag+'_'+role)
    register_events(work/'allow.json', events)
    report={'pass':False,'scope':'TRACKED_REVISION_SERVICES_ARCHIVE_REPLAY_REGRESSION','topics':topics,'configs':configs,'input':events,'acks':[],'records':{k:[] for k in topics if k!='input'},'service_paths':PATHS,'source_hashes':{r:sha(s) for r,s in sources.items()},'runtime_contract_sha256':sha((ROOT/'revision_runtime.py').read_bytes()),'source_report_sha256':REPORT_HASH}
    procs={}; reader=producer=admin=None
    def start(role):
        with (work/(role+'.log')).open('w') as log:
            procs[role]=subprocess.Popen([sys.executable,'-u','-m',MODULES[role]],cwd=ROOT,env={**os.environ,**configs[role]},stdout=log,stderr=subprocess.STDOUT)
    def alive():
        for r,proc in procs.items():
            if proc.poll() is not None: raise RuntimeError(r+' exited early')
    try:
        import requests
        models=requests.get('http://localhost:11435/api/tags',timeout=5).json()['models']; report['fast_model_tags']=models
        assert any(m['name']=='granite3-moe:1b' and m['digest']=='d84e1e38ee39effcc54c07565057c041992325c1aca40afe5e503d3c6d1370fb' for m in models),'Fast model digest mismatch'
        admin=KafkaAdminClient(bootstrap_servers=a.bootstrap); admin.create_topics([NewTopic(v,1,1) for v in topics.values()]); admin.close(); admin=None
        producer=KafkaProducer(bootstrap_servers=a.bootstrap,acks='all',value_serializer=canon,key_serializer=lambda x:x.encode())
        reader=KafkaConsumer(bootstrap_servers=a.bootstrap,enable_auto_commit=False,group_id=None,value_deserializer=json.loads)
        tps=[TopicPartition(v,0) for k,v in topics.items() if k!='input']; reader.assign(tps); reader.seek_to_beginning(*tps); rev={v:k for k,v in topics.items()}
        for r in ('fast','intervention'): start(r)
        deadline=time.monotonic()+80
        while not all('P2_CONSUMER_READY' in (work/(r+'.log')).read_text() for r in ('fast','intervention')):
            alive()
            if time.monotonic()>deadline: raise RuntimeError('Downstream readiness timeout')
            time.sleep(.2)
        for e in events:
            m=producer.send(topics['input'],key=e['user_id'],value=e).get(timeout=10); report['acks'].append({'id':e['semantic_event_id'],'offset':m.offset,'partition':m.partition})
        start('scheduler'); deadline=time.monotonic()+a.timeout; complete=None
        while time.monotonic()<deadline:
            alive()
            for tp,msgs in reader.poll(timeout_ms=500).items(): report['records'][rev[tp.topic]].extend({'offset':m.offset,'partition':m.partition,'value':m.value} for m in msgs)
            rr=report['records']; n=len(rr['audit']); d=sum(x['value']['outcome']=='DISPATCHED' for x in rr['audit']); ra=sum(x['value']['outcome']!='BACKEND_ACTION_COMPLETED' for x in rr['downstream']); ia=len(rr['downstream'])-ra
            if n==len(events) and ra==d and ia==len(rr['reasoning']) and len(rr['intervention'])==ia and ia>=2:
                if complete is None: complete=time.monotonic()
                if time.monotonic()-complete>=2: break
            else: complete=None
        for r, source in sources.items():
            assert (ROOT/PATHS[r]).read_bytes() == source, 'Source changed during run: '+r
        reconcile(report)
    except Exception as e:
        report['error']=repr(e); raise
    finally:
        for proc in procs.values():
            if proc.poll() is None: proc.send_signal(signal.SIGINT)
        for proc in procs.values():
            try: proc.wait(timeout=15)
            except subprocess.TimeoutExpired: proc.kill(); proc.wait()
        for obj in (reader,producer,admin):
            if obj:
                try: obj.close()
                except Exception: pass
        (work/'report.json').write_text(json.dumps(report,indent=2,ensure_ascii=False)); print('REPORT',work/'report.json',flush=True)
    print('REVISION_DOWNSTREAM_SMOKE_PASS',report['final_outcomes'],report['reasoner_outcomes'],report['actions'])
if __name__=='__main__':main()
