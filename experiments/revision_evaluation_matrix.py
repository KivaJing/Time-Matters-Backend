#!/usr/bin/env python3
"""Sequential matched full-pipeline comparisons. No run until --execute.
Stops at first integrity failure, retains every attempted run and pairing result.
"""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import random
import subprocess
import sys
import time
import uuid

ROOT=Path(__file__).resolve().parents[1]
RUNNER=ROOT/'experiments/revision_integrated_run.py'
from revision_integrated_run import MAX_USERS, MAX_STEPS, MAX_RAW


def parameter_specs():
    # 06C3A screening motivates these four live sensitivity arms. Four other
    # arms isolate holdback under ordered and moderate-disorder delivery.
    base=dict(disorder_sec=0,grace_sec=5,release_holdback_sec=0,window_size_sec=25,
              window_advance_sec=5,min_event_count=2,trajectory_delta=2.,trajectory_max_gap_sec=15)
    overrides={
        'ordered_h5':dict(release_holdback_sec=5),
        'ordered_h0':{},
        'window15_h0':dict(window_size_sec=15),
        'advance10_h0':dict(window_advance_sec=10),
        'min3_h0':dict(min_event_count=3),
        'delta1_5_h0':dict(trajectory_delta=1.5),
        'moderate_h20':dict(disorder_sec=15,grace_sec=20,release_holdback_sec=20),
        'moderate_h0':dict(disorder_sec=15,grace_sec=20),
    }
    return {name:{**base,**changes} for name,changes in overrides.items()}


def expected_live_parameters(spec):
    return dict(window_size_ms=spec['window_size_sec']*1000,window_advance_ms=spec['window_advance_sec']*1000,
                min_event_count=spec['min_event_count'],trajectory_delta=spec['trajectory_delta'],
                trajectory_max_gap_ms=spec['trajectory_max_gap_sec']*1000)


def screen_parameters(spec):
    from revision_parameter_screen import BASE
    return {**BASE,'size_ms':spec['window_size_sec']*1000,'advance_ms':spec['window_advance_sec']*1000,
            'min_count':spec['min_event_count'],'delta':spec['trajectory_delta'],'max_gap_ms':spec['trajectory_max_gap_sec']*1000}


def profiles(suite):
    base=['--rate-mode','token_bucket','--full-rate','3','--fast-rate','4','--denial','drop']
    if suite=='parameters':
        return {name:base+['--policy','hybrid','--routing','dynamic','--evidence-weight','0.2','--precision','continuous','--trajectory-mode','raw']+
                [v for k,value in spec.items() for v in ('--'+k.replace('_','-'),str(value))] for name,spec in parameter_specs().items()}
    if suite=='disorder':
        # Fixed 65s grace across all five delay bounds, plus short-grace
        # controls for ordered, 15s and 30s delivery. No confounded sweep.
        arms={f'delay{delay}_g{grace}':base+['--policy','hybrid','--routing','dynamic','--evidence-weight','0.2','--precision','continuous','--trajectory-mode','raw','--disorder-sec',str(delay),'--grace-sec',str(grace)] for delay,grace in ((0,5),(0,65),(5,65),(15,20),(15,65),(30,35),(30,65),(60,65))}
        arms['delay60_g65_h0']=arms['delay60_g65']+['--release-holdback-sec','0']
        return arms
    if suite=='trajectory':
        return {mode:base+['--policy','hybrid','--routing','dynamic','--evidence-weight','0.2','--precision','continuous','--trajectory-mode',mode] for mode in ('hopping','disjoint','raw')}
    if suite=='workload':
        return {f'{mode}_{precision}':base+['--policy','hybrid','--routing','dynamic','--evidence-weight','0.2','--precision',precision] for mode in ('mixed_risk','sustained_risk') for precision in ('integer','continuous')}
    if suite=='scaling':
        return {'hybrid_dynamic':base+['--policy','hybrid','--routing','dynamic','--evidence-weight','0.2']}
    if suite=='core':
        return {name:base+['--policy',policy,'--routing',route] for name,policy,route in (
            ('fifo_fixed','fifo','fixed'),('severity_fixed','severity_priority','fixed'),
            ('priority_coalesce_fixed','priority_coalesce','fixed'),('hybrid_fixed','hybrid','fixed'),('hybrid_dynamic','hybrid','dynamic'))}
    if suite=='admission':
        return {mode:base[:-2]+['--policy','hybrid','--routing','dynamic','--denial',mode] for mode in ('drop','wait','fallback','fallback_wait')}
    if suite=='rate':
        return {f'rate_{full}_{fast}':['--rate-mode','token_bucket','--policy','hybrid','--routing','dynamic','--denial','drop','--full-rate',str(full),'--fast-rate',str(fast)] for full,fast in ((1,2),(3,4),(6,8))}
    if suite=='evidence':
        return {f'weight_{w}':base+['--policy','hybrid','--routing','dynamic','--evidence-weight',str(w)] for w in (.0,.2,2.)}
    if suite=='routes':
        return {name:base+['--policy','hybrid','--routing','dynamic','--force-route',force] for name,force in (('hybrid',''),('fast_only','fast_llm'),('full_only','llm'),('rule_only','rule_based'))}
    raise ValueError(suite)


def plan(a):
    arms=profiles(a.suite); result=[]
    if getattr(a,'profiles',None):
        arms={name:arms[name] for name in a.profiles}
    loads=getattr(a,'loads',None) or ([10,50,100,200] if a.suite=='scaling' else [a.users])
    publication=getattr(a,'publication_policy',None) or ('state_change_ttl' if a.suite=='scaling' else 'all_matched_windows')
    for seed in a.seeds:
        for users in loads:
            order=list(arms);random.Random(seed).shuffle(order)
            for name in order:
                mode=name.rsplit('_',1)[0] if a.suite=='workload' else a.mode
                args=[sys.executable,str(RUNNER),'--execute','--evaluation','--source-clock','planned','--publication-policy',publication,
                      '--bootstrap',a.bootstrap,'--ksql-url',a.ksql_url,'--mode',mode,'--users',str(users),'--steps',str(a.steps),
                      '--interval',str(a.interval),'--jitter',str(a.jitter),'--seed',str(getattr(a,'schedule_seed',2026) if a.suite in ('workload','trajectory','disorder','parameters') else seed),'--warmup',str(a.warmup),'--timeout',str(a.timeout),
                      '--docker-project',getattr(a,'docker_project','kafka-cep-prototype'),'--resource-interval',str(getattr(a,'resource_interval',5))]
                if getattr(a,'skip_external_resources',False):args+=['--skip-external-resources']
                if a.synchronized:args+=['--synchronized']
                args+=arms[name]
                if a.suite in ('workload','trajectory','disorder','parameters'):args+=['--behavior-seed',str(seed)]
                result.append({'seed':seed,'users':users,'profile':name,'command':args})
    return result


def flatten(report,profile,seed):
    m=report['evaluation_metrics'];h=m['high_or_very_high'];medium=m['by_severity'].get('MEDIUM',{});n=len(report['input']);out=report['final_outcomes'];e=m['risk_episodes']
    online=m['by_confirmation_trigger'].get('ONLINE_PROGRESS',{})
    def p95(metric):return online.get(metric,{}).get('p95')
    return dict(seed=seed,profile=profile,run_id=report['run_id'],users=report['workload']['users'],steps=report['workload']['steps'],interval_sec=report['workload']['interval'],semantic=n,backend=out.get('BACKEND_ACTION_COMPLETED',0),coalesced=out.get('COALESCED',0),
                dropped=out.get('DROPPED',0),reasoner_terminated=n-sum(out.get(k,0) for k in ('BACKEND_ACTION_COMPLETED','COALESCED','DROPPED','REJECTED')),
                high_offered=h.get('input',0),high_backend=h.get('BACKEND_ACTION_COMPLETED',0),high_coping=h.get('coping_message',0),high_dropped=h.get('DROPPED',0),high_coalesced=h.get('COALESCED',0),
                medium_offered=medium.get('input',0),medium_backend=medium.get('BACKEND_ACTION_COMPLETED',0),medium_coping=medium.get('coping_message',0),medium_dropped=medium.get('DROPPED',0),medium_coalesced=medium.get('COALESCED',0),
                risk_episodes=e['episodes'],episodes_coping=e['coping_generated'],episodes_no_coping=e['no_coping_by_end'],episodes_coping_30s=e['coping_by_deadline']['30000'],
                online_completed_sent_to_backend_p95_ms=p95('source_sent_to_backend_ms'),online_sent_to_confirmation_p95_ms=p95('source_sent_to_confirmation_ms'),
                online_scheduler_queue_wait_p95_ms=p95('scheduler_queue_wait_ms'),route_changes=m['route_changes'].get('changed',0),fallback_dispatch=m['route_changes'].get('fallback_dispatch',0),
                llm_completed=report['reasoner_outcomes'].get('REASONING_COMPLETED',0),llm_fallback=report['reasoner_outcomes'].get('REASONING_FALLBACK',0),
                raw_schema_valid=report['raw_model_schema_valid_count'],model_outputs=report['model_output_count'],backend_per_active_sec=m['backend_actions_per_active_sec'],
                nominal_raw_per_sec=m.get('nominal_offered_raw_per_sec'),achieved_raw_ack_per_sec=m.get('source_raw_ack_rate_per_sec'),
                source_emission_lateness_p95_ms=m['source_emission_lateness_ms']['p95'],
                marker_ack_to_verified_p95_ms=m.get('online_progress_ack_to_verified_ms',{}).get('p95'),observed_drain_ms=m.get('observed_drain_ms'),
                external_resource_coverage=report.get('external_resources',{}).get('all_targets_sampled',False),
                external_sample_count=report.get('external_resources',{}).get('sample_count',0))



STATE_FIELDS=('craving','stress','motivation','self_efficacy')


def verify_precision_pair(left,right):
    """Check actual ACKed raw values, not just claimed generator fingerprints."""
    if {left['precision'],right['precision']}!={'integer','continuous'}:
        raise ValueError('Expected one integer and one continuous arm')
    a,b=(left,right) if left['precision']=='integer' else (right,left)
    for key in ('mode','behavior_seed','latent_trajectory_sha256','planned_schedule_sha256'):
        if a[key]!=b[key]:raise ValueError('Precision pair design mismatch: '+key)
    if a['source_clock']!='planned' or b['source_clock']!='planned':
        raise ValueError('Pair needs aligned planned event time')
    def rows(source):
        epoch=source['event_time_epoch_ms']
        result=[]
        for r in source['raw']:
            v=dict(r['value'])
            for k in ('run_id','event_id','sent_at_ms'):v.pop(k)
            for k in ('timestamp','scenario_onset_ms','planned_emit_ms'):v[k]-=epoch
            result.append((r['offset'],v))
        return result
    ar,br=rows(a),rows(b)
    if len(ar)!=len(br) or len(ar)!=a['users']*a['steps'] or len(br)!=b['users']*b['steps']:
        raise ValueError('Precision pair raw count mismatch')
    changed=0;changed_fields={k:0 for k in STATE_FIELDS}
    for (oa,x),(ob,y) in zip(ar,br):
        if oa!=ob:raise ValueError('Precision pair offset mismatch')
        if {k:v for k,v in x.items() if k not in STATE_FIELDS}!={k:v for k,v in y.items() if k not in STATE_FIELDS}:
            raise ValueError('Precision pair non-numeric state or schedule mismatch')
        different=False
        for k in STATE_FIELDS:
            if type(x[k]) is not int or type(y[k]) is not float or x[k]!=int(round(y[k])):
                raise ValueError('Precision pair value not a rounded counterpart: '+k)
            if x[k]!=y[k]:changed_fields[k]+=1;different=True
        changed+=different
    return dict(pass_=True,mode=a['mode'],behavior_seed=a['behavior_seed'],raw_rows=len(ar),changed_rows=changed,changed_fields=changed_fields,
                latent_trajectory_sha256=a['latent_trajectory_sha256'],planned_schedule_sha256=a['planned_schedule_sha256'])

def run(a,items):
    work=ROOT/'runs'/('matrix_'+uuid.uuid4().hex[:12]);work.mkdir(parents=True)
    pair_sources={}; schedule_signatures={}; delivery_signatures={}; parameter_signatures={}
    path=work/'matrix.json';summary={'pass':False,'suite':a.suite,'scope':'LOAD_STRATIFIED_FULL_PIPELINE' if a.suite=='scaling' else 'MATCHED_LOGICAL_INPUT_FULL_PIPELINE_NOT_IDENTICAL_REAL_ARRIVAL_TIMES','arguments':vars(a),
                      'matrix_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),'plan':items,'runs':[],'rows':[],'matched_signatures':{}}
    if a.suite in ('disorder','parameters'):
        summary['scope']='BOUNDED_DISORDER_ON_MATCHED_FINITE_SOURCE_WITH_GRACE_AND_RELEASE_HOLDBACK_CONTROLS'
        summary['matched_delivery_signatures']=delivery_signatures
    if a.suite=='parameters':
        summary['scope']='MATCHED_RAW_INPUT_LIVE_PARAMETER_SENSITIVITY_AND_HOLDBACK_CONTROLS'
        summary['matched_parameter_signatures']=parameter_signatures
        summary['parameter_screen_sha256']=hashlib.sha256((ROOT/'experiments/revision_parameter_screen.py').read_bytes()).hexdigest()
    if a.suite=='workload':
        summary['scope']='FACTORIAL_SIMULATOR_PRECISION_ON_REVISED_LIVE_PIPELINE_WITH_MATCHED_PRECISION_PAIRS'
        summary['precision_pairs']={}
    def save():
        tmp=path.with_suffix('.tmp');tmp.write_text(json.dumps(summary,indent=2,allow_nan=False));tmp.replace(path)
        paths=[str(work.relative_to(ROOT))]
        for entry in summary['runs']:
            if entry['run_path']:
                run_dir=Path(entry['run_path']).resolve().parent
                if run_dir.parent==ROOT/'runs' and run_dir.name.startswith('rev_'):
                    paths.append(str(run_dir.relative_to(ROOT)))
        (work/'archive_paths.txt').write_text('\n'.join(dict.fromkeys(paths))+'\n')
        if summary['rows']:
            with (work/'summary.csv').open('w',newline='') as f:
                writer=csv.DictWriter(f,fieldnames=list(summary['rows'][0]));writer.writeheader();writer.writerows(summary['rows'])
    print('MATRIX_REPORT',path,flush=True);save()
    try:
        for i,item in enumerate(items):
            entry={**item,'pass':False,'run_path':None};summary['runs'].append(entry);save()
            print('MATRIX_RUN',i+1,len(items),item['seed'],item['profile'],flush=True)
            log=work/(f'{i+1:02d}_{item["seed"]}_{item["profile"]}.log')
            with log.open('w') as f, subprocess.Popen(item['command'],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1) as proc:
                try:
                    for line in proc.stdout:
                        f.write(line);f.flush();print(line,end='',flush=True)
                        if line.startswith('REPORT '):entry['run_path']=line.strip().split(' ',1)[1];save()
                    rc=proc.wait()
                except BaseException:
                    if proc.poll() is None:proc.send_signal(2)
                    proc.wait();raise
            entry['returncode']=rc
            if rc or not entry['run_path']:raise RuntimeError('Integrated run failed; retained evidence: '+str(entry))
            rpath=Path(entry['run_path']);r=json.loads(rpath.read_text())
            if not r['pass']:raise RuntimeError('Run report failed')
            entry['report_sha256']=hashlib.sha256(rpath.read_bytes()).hexdigest()
            entry['source_hashes']=r['source_hashes']
            if summary.get('source_hashes') and summary['source_hashes']!=r['source_hashes']:raise RuntimeError('Code changed between arms')
            summary['source_hashes']=r['source_hashes']
            signature=r['evaluation_metrics']['matched_signatures'];seed=str(item['seed'])+':'+str(item['users'])
            if not signature:raise RuntimeError('No logical pairing signature')
            entry['matched_signatures']=signature
            row=flatten(r,item['profile'],item['seed'])
            if a.suite=='workload':
                source=json.loads((rpath.parent/'source.json').read_text())
                design=r['source_design'];mode=design['mode'];precision=design['precision']
                if item['profile']!=f'{mode}_{precision}' or design['behavior_seed']!=item['seed']:
                    raise RuntimeError('Unexpected workload arm')
                if any(source[k]!=v for k,v in design.items()):raise RuntimeError('Source design/report mismatch')
                schedule=design['planned_schedule_sha256']
                if schedule_signatures.setdefault(seed,schedule)!=schedule:raise RuntimeError('Schedule mismatch across workload arms')
                key=seed+':'+mode
                if key in pair_sources:
                    other=json.loads(pair_sources.pop(key).read_text())
                    summary['precision_pairs'][key]=verify_precision_pair(other,source)
                else:pair_sources[key]=rpath.parent/'source.json'
                summary['matched_signatures'][seed+':'+item['profile']]=signature
                entry['source_design']=design
                cf=r['window_counterfactual']
                row.update(mode=mode,precision=precision,behavior_seed=design['behavior_seed'],
                           planned_schedule_sha256=schedule,latent_trajectory_sha256=design['latent_trajectory_sha256'])
                for rule,counts in cf['rule_counts'].items():
                    for field in ('first_seen_candidate','confirmed_candidate','first_seen_dominant','confirmed_dominant'):
                        row[rule+'_'+field]=counts[field]
                for rule,phase in (('R2','stress_rising'),('R3','craving_rising')):
                    triples=[t for t in cf['latest_eligible_triples'] if t['rule']==rule and t['all_min2']]
                    row[rule+'_eligible_min2']=len(triples)
                    row[rule+'_within_target_episode_min2']=sum(t.get('within_episode',False) and t.get('member_scenarios')==[phase] for t in triples)
            elif a.suite in ('disorder','parameters'):
                audit=r['disorder_audit'];design=r['source_design'];m=r['evaluation_metrics'];episode=m['risk_episodes']
                assert audit['pass_'] and design['behavior_seed']==item['seed'] and design['precision']=='continuous'
                assert r['trajectory_audit']['mode']=='raw'
                matched={'raw':audit['raw_signature'],'schedule':design['planned_schedule_sha256'],'latent':design['latent_trajectory_sha256']}
                if a.suite=='disorder':
                    expected=f'delay{int(design["disorder_sec"])}_g{design["grace_sec"]}'+('_h0' if audit['release_holdback_ms']==0 else '')
                    assert item['profile']==expected
                    matched['window_rule_support']=audit['window_rule_support_signature']
                else:
                    spec=parameter_specs()[item['profile']];actual=r['live_parameters']
                    assert actual==expected_live_parameters(spec)
                    assert (design['disorder_sec'],design['grace_sec'],audit['release_holdback_ms'])==(spec['disorder_sec'],spec['grace_sec'],spec['release_holdback_sec']*1000)
                    parameter_key=seed+':'+json.dumps(actual,sort_keys=True,separators=(',',':'))
                    support=audit['window_rule_support_signature']
                    if parameter_signatures.setdefault(parameter_key,support)!=support:
                        raise RuntimeError('Fixed-parameter holdback/disorder controls changed semantic support')
                    # Changed window/threshold arms may legitimately have different
                    # semantic counts. Independently re-evaluate their entire final
                    # ledger using the actual raw input and requested parameters.
                    from revision_parameter_screen import screen
                    up=json.loads((rpath.parent/'upstream.json').read_text())
                    entry['parameter_recheck']=screen(up,screen_parameters(spec),verify_baseline=True)
                    entry['live_parameters']=actual
                    row.update(actual)
                if summary['matched_signatures'].setdefault(seed,matched)!=matched:
                    raise RuntimeError('Matched logical input or fixed-config semantic support mismatch; preserve results for investigation')
                delivery_key=seed+':'+str(design['disorder_sec'])
                delivery_match={'arrival':audit['arrival_order_signature'],'plan':design['delivery_plan_sha256'],'disorder_seed':design['disorder_seed']}
                if delivery_signatures.setdefault(delivery_key,delivery_match)!=delivery_match:raise RuntimeError('Disorder delivery schedule mismatch between grace/holdback arms')
                entry['disorder_audit']=audit;entry['source_design']=design;entry['trajectory_audit']=r['trajectory_audit']
                row.update(disorder_sec=design['disorder_sec'],grace_sec=design['grace_sec'],release_holdback_sec=audit['release_holdback_ms']/1000,disorder_seed=design['disorder_seed'],global_late_count=audit['global_late_count'],per_user_late_count=audit['per_user_late_count'],max_global_lateness_ms=audit['max_global_lateness_ms'],mean_planned_delivery_delay_ms=audit['mean_planned_delivery_delay_ms'],max_planned_delivery_delay_ms=audit['max_planned_delivery_delay_ms'],
                           event_time_episodes_coping_30s=episode['coping_by_event_time_deadline']['30000'],event_time_episodes_coping_60s=episode['coping_by_event_time_deadline']['60000'],event_time_onset_to_first_coping_p95_ms=episode['event_time_onset_to_first_coping_ms']['p95'],
                           online_event_time_to_confirmation_p95_ms=m['by_confirmation_trigger'].get('ONLINE_PROGRESS',{}).get('source_event_time_to_confirmation_ms',{}).get('p95'),terminal_window_count=sum(x['new_closed_windows'] for x in r['progress_latencies'] if x['terminal']),
                           raw_signature=audit['raw_signature'],window_rule_support_signature=audit['window_rule_support_signature'])
                for rule,values in r['trajectory_audit']['rules'].items():
                    for key,v in values.items():
                        if isinstance(v,int):row[rule+'_'+key]=v
            elif a.suite=='trajectory':
                audit=r['trajectory_audit'];design=r['source_design']
                if not audit['pass_'] or audit['mode']!=item['profile'] or design['behavior_seed']!=item['seed'] or design['precision']!='continuous':
                    raise RuntimeError('Unexpected trajectory arm or failed evidence verification')
                matched={'raw':signature['raw'],'aggregates':audit['aggregate_signature'],'schedule':design['planned_schedule_sha256'],'latent':design['latent_trajectory_sha256']}
                prior=summary['matched_signatures'].setdefault(seed,matched)
                if prior!=matched:raise RuntimeError('Trajectory raw/aggregate pairing mismatch')
                for rule,values in audit['rules'].items():
                    for key,v in values.items():
                        if isinstance(v,int):row[rule+'_'+key]=v
                entry['trajectory_audit']=audit
            else:
                prior=summary['matched_signatures'].setdefault(seed,signature)
                if signature!=prior:raise RuntimeError('Matched logical input/window/semantic signature mismatch; do not pool these arms')
            entry['pass']=True;summary['rows'].append(row);save()
            print('MATRIX_RUN_PASS',json.dumps(row),flush=True)
        if pair_sources:raise RuntimeError('Incomplete workload precision pair')
        summary['pass']=True
    except BaseException as e:
        summary['error']=repr(e);raise
    finally:
        save();print('MATRIX_REPORT',path,flush=True)
    print('REVISION_MATRIX_PASS',len(items),flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--execute',action='store_true');p.add_argument('--suite',choices=('core','admission','rate','evidence','routes','scaling','workload','trajectory','disorder','parameters'),default='core')
    p.add_argument('--profiles',nargs='+',help='Optional subset of suite profiles for a pilot');p.add_argument('--loads',type=int,nargs='+');p.add_argument('--publication-policy',choices=('all_matched_windows','state_change_ttl'));
    p.add_argument('--docker-project',default='kafka-cep-prototype');p.add_argument('--resource-interval',type=float,default=5);p.add_argument('--skip-external-resources',action='store_true');
    p.add_argument('--schedule-seed',type=int,default=2026,help='fixed schedule seed for workload suite; --seeds are behavior seeds there')
    p.add_argument('--seeds',type=int,nargs='+',default=[42]);p.add_argument('--users',type=int,default=18);p.add_argument('--steps',type=int,default=12)
    p.add_argument('--interval',type=float,default=5);p.add_argument('--jitter',type=float,default=.1);p.add_argument('--synchronized',action='store_true')
    p.add_argument('--mode',choices=('coverage','mixed_risk','sustained_risk'),default='coverage');p.add_argument('--warmup',type=int,default=1);p.add_argument('--timeout',type=int,default=120)
    p.add_argument('--bootstrap',default='localhost:9092');p.add_argument('--ksql-url',default='http://localhost:8088');a=p.parse_args()
    if not __debug__:p.error('Run without -O')
    loads=getattr(a,'loads',None) or ([10,50,100,200] if a.suite=='scaling' else [a.users])
    if len(set(a.seeds))!=len(a.seeds) or len(set(loads))!=len(loads) or any(not 1<=n<=MAX_USERS or n*a.steps>MAX_RAW or (a.suite!='workload' and a.mode=='coverage' and n%9) for n in loads):p.error('Invalid unique seeds or bounded user count')
    if a.suite!='scaling' and a.publication_policy=='state_change_ttl':p.error('Matched policy arms require all_matched_windows: wall-time TTL makes offered semantic counts runtime-dependent')
    if not 2<=a.resource_interval<=60:p.error('Invalid resource interval')
    if not 12<=a.steps<=MAX_STEPS or a.interval<1 or not 0<=a.jitter<a.interval/2 or not 0<=a.warmup<=3 or a.timeout<15:p.error('Invalid workload or warm-up')
    if a.suite in ('trajectory','disorder','parameters') and a.mode!='sustained_risk':p.error('Trajectory/disorder/parameter matrix uses sustained_risk')
    if a.profiles and (len(set(a.profiles))!=len(a.profiles) or not set(a.profiles)<=set(profiles(a.suite))):p.error('Unknown/duplicate profile')
    items=plan(a);print('MATRIX_PLAN',json.dumps([{'seed':x['seed'],'users':x['users'],'profile':x['profile']} for x in items]),flush=True)
    if a.execute:run(a,items)

if __name__=='__main__':main()
