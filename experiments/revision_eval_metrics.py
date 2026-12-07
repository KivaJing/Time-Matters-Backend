"""Run-level metrics with all-event and all-scenario denominators.
No claim of clinical thresholds or real user delivery. Latency summaries of
completed paths are deliberately reported alongside missed outcomes.
"""
from collections import Counter, defaultdict
import hashlib
import json
import math
import os
import time


def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()


def distribution(values):
    xs=sorted(values)
    if not xs: return dict(n=0,mean=None,p50=None,p95=None,p99=None,max=None)
    def percentile(p):
        k=(len(xs)-1)*p; i=math.floor(k);j=math.ceil(k)
        return xs[i]+(xs[j]-xs[i])*(k-i)
    return dict(n=len(xs),mean=sum(xs)/len(xs),p50=percentile(.5),p95=percentile(.95),p99=percentile(.99),max=xs[-1])


def signatures(source, upstream, inputs):
    """Only a planned event-time run is eligible for exact logical pairing."""
    if source.get('source_clock')!='planned': return None
    epoch=source['event_time_epoch_ms']
    raw=[]
    for r in source['raw']:
        v=r['value']
        raw.append({**{k:x for k,x in v.items() if k not in ('event_id','run_id','sent_at_ms','timestamp','planned_emit_ms','scenario_onset_ms')},
                    'timestamp_rel':v['timestamp']-epoch,'scenario_onset_rel':v['scenario_onset_ms']-epoch})
    windows=[]
    for r in upstream['window_ledger']:
        a=r['aggregate']
        windows.append([r['user_id'],r['window_start_ms']-epoch,r['window_end_ms']-epoch,r['outcome'],r['dominant_rule'],r['all_rules'],
                        {k:v for k,v in a.items() if k in ('event_count','last_event_ts_ms') or k.startswith('latest_') or k.endswith(('_avg','_min','_max'))}])
        windows[-1][-1]['last_event_ts_ms']-=epoch
    semantics=[]
    for e in inputs:
        ev={k:v for k,v in e['evidence'].items() if k!='ksql_latency_ms'}
        semantics.append([e['user_id'],e['source_window_start_ms']-epoch,e['source_window_end_ms']-epoch,e['rule_id'],e['severity'],e['semantic_type'],ev])
    return {'raw':digest(raw),'windows':digest(sorted(windows,key=lambda x:(x[0],x[1]))),'semantic':digest(sorted(semantics,key=lambda x:(x[0],x[1])))}


def metrics(report, source, upstream, deadlines=(15000,30000,60000)):
    rec={k:[r['value'] for r in v] for k,v in report['records'].items()}
    events={e['semantic_event_id']:e for e in report['input']}
    actions={v['semantic_event_id']:v for v in rec['intervention']}
    reasons={v['semantic_event_id']:v for v in rec['reasoning']}
    audit={v['semantic_event_id']:v for v in rec['audit']}
    final=report['final_by_id']
    # The first physical emission in each simulator-defined scenario episode.
    episodes={}
    for row in source['raw']:
        e=row['value'];k=(e['user_id'],e['scenario_onset_ms'])
        if k not in episodes:
            episodes[k]=dict(user_id=k[0],onset_event_ms=k[1],onset_sent_ms=e['sent_at_ms'],scenario=e['scenario'],semantic_ids=[],message_times=[],action_times=[],raw_observations=0,receptive_not_in_meeting_observations=0)
        episodes[k]['onset_sent_ms']=min(episodes[k]['onset_sent_ms'],e['sent_at_ms'])
        episodes[k]['raw_observations']+=1
        episodes[k]['receptive_not_in_meeting_observations']+=int(e.get('receptivity')==1 and e.get('in_meeting')==0)
    by_severity=defaultdict(Counter);by_trigger=defaultdict(lambda:defaultdict(list));rows=[]
    counts=Counter();route_changes=Counter()
    for eid,e in events.items():
        ep=episodes[(e['user_id'],e['source_scenario_onset_ms'])]
        ep['semantic_ids'].append(eid)
        o=final[eid];group=by_severity[e['severity']];group['input']+=1;group[o]+=1
        v=actions.get(eid);a=audit[eid];r=reasons.get(eid)
        if a.get('initial_route') and a.get('preferred_route'):
            route_changes['compared']+=1
            route_changes['changed']+=a['initial_route']!=a['preferred_route']
        if a.get('admission_reason')=='full_rate_limit_fallback':route_changes['fallback_dispatch']+=1
        w=a.get('scheduler_queue_wait_ms')
        if w is not None:by_trigger[e['confirmation_trigger']]['scheduler_queue_wait_ms'].append(w)
        row=dict(semantic_event_id=eid,user_id=e['user_id'],severity=e['severity'],rule=e['rule_id'],
                 confirmation_trigger=e['confirmation_trigger'],final_outcome=o,
                 initial_route=a.get('initial_route'),preferred_route=a.get('preferred_route'),actual_route=a.get('selected_route'),
                 scheduler_queue_wait_ms=w,source_sent_to_confirmation_ms=e['confirmed_at_ms']-e['source_last_sent_at_ms'],
                 source_event_time_to_confirmation_ms=e['confirmed_at_ms']-e['source_last_event_ts_ms'],
                 scenario=e['source_latest_scenario'],scenario_onset_sent_ms=ep['onset_sent_ms'])
        by_trigger[e['confirmation_trigger']]['source_sent_to_confirmation_ms'].append(row['source_sent_to_confirmation_ms'])
        by_trigger[e['confirmation_trigger']]['source_event_time_to_confirmation_ms'].append(row['source_event_time_to_confirmation_ms'])
        if r is not None:
            row['llm_latency_ms']=r.get('llm_latency_ms',r.get('llm_ms'))
        if v:
            t=v['intervention_ts_ms']; ep['action_times'].append(t)
            row.update(action=v['action'],backend_ts_ms=t,source_sent_to_backend_ms=t-e['source_last_sent_at_ms'],
                       confirmation_to_backend_ms=t-e['confirmed_at_ms'],scenario_onset_sent_to_backend_ms=t-ep['onset_sent_ms'],
                       source_event_time_to_backend_ms=t-e['source_last_event_ts_ms'],scenario_event_time_to_backend_ms=t-ep['onset_event_ms'])
            for k in ('source_sent_to_backend_ms','confirmation_to_backend_ms','scenario_onset_sent_to_backend_ms','source_event_time_to_backend_ms','scenario_event_time_to_backend_ms'):
                by_trigger[e['confirmation_trigger']][k].append(row[k])
            if v['action']=='SEND_COPING_MESSAGE':
                group['coping_message']+=1;ep['message_times'].append(t)
                for d in deadlines:
                    if 0<=t-ep['onset_sent_ms']<=d:group['coping_by_onset_'+str(d)+'ms']+=1
        rows.append(row)
    # Risk opportunities are defined by the simulator condition, not by whether
    # the system happened to detect a HIGH event. R0 and baseline are excluded.
    risk=[e for e in episodes.values() if e['scenario']!='baseline' and e['scenario']!='coverage_R0']
    for e in episodes.values():
        e['published_semantic_count']=len(e['semantic_ids'])
        e['first_backend_delay_ms']=min(e['action_times'])-e['onset_sent_ms'] if e['action_times'] else None
        e['first_coping_event_time_delay_ms']=min(e['message_times'])-e['onset_event_ms'] if e['message_times'] else None
        e['first_coping_delay_ms']=min(e['message_times'])-e['onset_sent_ms'] if e['message_times'] else None
        e['has_high_semantic']=any(events[x]['severity'] in ('HIGH','VERY_HIGH') for x in e['semantic_ids'])
    def opportunity_summary(es):
        n=len(es);detected=sum(e['published_semantic_count']>0 for e in es);messages=[e['first_coping_delay_ms'] for e in es if e['first_coping_delay_ms'] is not None]
        return dict(episodes=n,semantic_detected=detected,backend_action=sum(e['first_backend_delay_ms'] is not None for e in es),coping_generated=len(messages),
                    no_coping_by_end=n-len(messages),onset_to_first_coping_ms=distribution(messages),
                    event_time_onset_to_first_coping_ms=distribution([e['first_coping_event_time_delay_ms'] for e in es if e['first_coping_event_time_delay_ms'] is not None]),
                    coping_by_event_time_deadline={str(d):sum(e['first_coping_event_time_delay_ms'] is not None and 0<=e['first_coping_event_time_delay_ms']<=d for e in es) for d in deadlines},
                    coping_by_deadline={str(d):sum(0<=v<=d for v in messages) for d in deadlines})
    for e in risk:counts[e['scenario']]+=1
    outcomes={k:dict(v) for k,v in by_severity.items()}
    high=Counter(by_severity['HIGH']);high.update(by_severity['VERY_HIGH'])
    # All-event denominators, including coalesced, dropped, expired and fallback.
    duration=(max((x['value']['sent_at_ms'] for x in source['raw']),default=0)-min((x['value']['sent_at_ms'] for x in source['raw']),default=0))/1000
    slip=[x['value']['sent_at_ms']-x['value']['planned_emit_ms'] for x in source['raw']]
    return dict(scope='SIMULATED_SCENARIO_ONSET_AND_BACKEND_OUTPUT_NOT_CLINICAL_DELIVERY',
                deadline_targets_ms=list(deadlines),deadlines_are_engineering_targets=True,
                by_severity=outcomes,high_or_very_high=dict(high),route_changes=dict(route_changes),
                drop_reason_counts=dict(Counter(v.get('reason') for v in rec['audit'] if v['outcome']=='DROPPED')),
                by_confirmation_trigger={k:{m:distribution(v) for m,v in d.items()} for k,d in by_trigger.items()},
                risk_episodes=opportunity_summary(risk),risk_episodes_by_scenario={s:opportunity_summary([e for e in risk if e['scenario']==s]) for s in counts},
                risk_episodes_with_receptive_nonmeeting_observation=opportunity_summary([e for e in risk if e['receptive_not_in_meeting_observations']>0]),
                risk_episodes_without_receptive_nonmeeting_observation=opportunity_summary([e for e in risk if e['receptive_not_in_meeting_observations']==0]),
                episodes=list(episodes.values()),event_rows=rows,source_emission_span_sec=duration,
                source_emission_lateness_ms=distribution(slip),matched_signatures=signatures(source,upstream,report['input']))


def sample_processes(procs):
    """Only runner-owned Python processes; excludes external Kafka/ksql/Ollama."""
    result={'epoch_ms':time.time_ns()//1000000,'processes':{}}
    for name,p in procs.items():
        try:
            with open('/proc/'+str(p.pid)+'/stat') as f: fields=f.read().rsplit(')',1)[1].split()
            with open('/proc/'+str(p.pid)+'/status') as f: status=f.read().splitlines()
            rss=next(int(s.split()[1]) for s in status if s.startswith('VmRSS:'))
            cpu=(int(fields[11])+int(fields[12]))/os.sysconf('SC_CLK_TCK')
            result['processes'][name]={'cpu_seconds':cpu,'rss_kib':rss}
        except (OSError,ValueError,StopIteration,IndexError):pass
    return result


def first_seen_comparison(upstream, config):
    """Matched-changelog counterfactual, NOT a live legacy backend rerun.

    Use the original first-seen StateStore and rules on actual revision CEP
    updates in arrival order, with the original required-field checks. Compare
    candidate/dominant matches with the confirmed ledger before any publication
    suppression. Same real changelog; no independent labels or performance claim.
    """
    from rule_engine.state_store import StateStore
    from rule_engine.rules import evaluate_rules
    state=StateStore(config); old={}; missing=0;duplicates=0
    required=('run_id','user_id','window_start_ms','window_end_ms','event_count',
              'craving_avg','stress_avg','motivation_avg','self_efficacy_avg','latest_receptivity','ksql_latency_ms')
    for r in upstream['changes']:
        v=r['value']
        if any(v.get(k) is None for k in required):missing+=1;continue
        if state.is_duplicate(v):duplicates+=1;continue
        key=(v['user_id'],v['window_start_ms'],v['window_end_ms'])
        match=evaluate_rules(v,config,state)
        old[key]={'event_count':v['event_count'],'rules':{x['rule_id'] for x in match['all_candidates']} if match else set(),'dominant':match['rule_id'] if match else None}
    new={(r['user_id'],r['window_start_ms'],r['window_end_ms']):r for r in upstream['window_ledger']}
    counts={}
    for rule in ('R'+str(i) for i in range(9)):
        a={k for k,v in old.items() if rule in v['rules']};b={k for k,v in new.items() if rule in v['all_rules']}
        counts[rule]={'first_seen_candidate':len(a),'confirmed_candidate':len(b),'both':len(a&b),
                      'first_only':len(a-b),'confirmed_only':len(b-a),
                      'first_seen_dominant':sum(v['dominant']==rule for v in old.values()),
                      'confirmed_dominant':sum(v['dominant_rule']==rule for v in new.values())}
    # Count contiguous, strictly rising latest-state triples, with and without
    # the semantic minimum count; attribute their terminal window to source step.
    grouped=defaultdict(list);raw={r['offset']:r['value'] for r in upstream['raw']}
    for r in new.values():grouped[r['user_id']].append(r)
    raw_by_id={v['event_id']:v for v in raw.values()}
    triples=[]
    for group in grouped.values():
        group.sort(key=lambda r:r['window_start_ms'])
        for a,b,c in zip(group,group[1:],group[2:]):
            if b['window_start_ms']-a['window_start_ms']!=upstream.get('window_advance_ms',5000) or c['window_start_ms']-b['window_start_ms']!=upstream.get('window_advance_ms',5000):continue
            for rule,field in [('R2','stress_avg'),('R3','craving_avg')]:
                values=[r['aggregate'][field] for r in (a,b,c)]
                if values[0]<values[1]<values[2] and values[2]-values[0]>=2:
                    context=raw[c['context_source_offset']]
                    members=[raw_by_id[eid] for eid in set(a['source_event_ids']+b['source_event_ids']+c['source_event_ids'])]
                    scenarios=sorted({v['scenario'] for v in members})
                    same_episode=len({(v['scenario'],v['scenario_onset_ms']) for v in members})==1
                    triples.append(dict(rule=rule,user_id=c['user_id'],window_start_ms=c['window_start_ms'],values=values,
                                        event_counts=[r['event_count'] for r in (a,b,c)],all_min2=all(r['event_count']>=2 for r in (a,b,c)),
                                        source_step=context.get('logical_step',context['source_seq']),scenario=context['scenario'],within_episode=same_episode,member_scenarios=scenarios,member_steps=sorted({v.get('logical_step',v['source_seq']) for v in members})))
    return dict(scope='ACTUAL_REVISION_CHANGELOG_COUNTERFACTUAL_NOT_LEGACY_RUNTIME_OR_EXTERNAL_TRUTH',
                first_seen_evaluated=len(old),legacy_required_field_skips=missing,legacy_duplicate_skips=duplicates,
                latest_triples_method='HOPPING_WINDOW_MEANS_DIAGNOSTIC',confirmed_trajectory_mode=upstream.get('trajectory_mode','hopping'),
                first_seen_event_count_distribution=dict(Counter(v['event_count'] for v in old.values())),
                confirmed_windows=len(new),rule_counts=counts,latest_eligible_triples=triples,
                latest_triple_counts=dict(Counter(x['rule'] for x in triples)),
                latest_triple_counts_min2=dict(Counter(x['rule'] for x in triples if x['all_min2'])))
