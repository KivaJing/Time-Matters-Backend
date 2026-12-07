"""Live single-owner, single-partition confirmed-window semantic service.
Producer progress is verified against actual raw Kafka bytes. ksqlDB changes are
compared with an independent fold before release. Not a general Kafka watermark.
No automatic restart; an incomplete run is evidence of failure, not success.
"""
import json
import math
import time
import os
from collections import defaultdict, deque, Counter
from pathlib import Path
from revision_runtime import (fingerprint, canonical, source_prefix_next, upstream_scope,
                              register_events, write_json_atomic, registry_path_for_scope, DeltaJournal)
from .window_contract import membership_keys, aggregate_members, compare_windows, parse_message, LATEST_FIELDS
from .state_store import ConfirmedStateStore
from .rules import evaluate_rules
from .trajectory import MODES, DELTA, MAX_GAP_MS, PrefixIndex, HoppingEvidence, raw_evidence


class ConfirmedPipeline:
    def __init__(self, tag, users, config, build_semantic):
        self.tag=tag; self.users=set(users); self.config=config; self.build_semantic=build_semantic
        self.config_hash=fingerprint(config); cfg=config['confirmed_pipeline']
        self.size=cfg['window_size_ms']; self.advance=cfg['advance_ms']; self.grace=cfg['grace_ms']; self.minimum=cfg['min_event_count']
        self.publication_policy=cfg['publication_policy']
        self.bounded_disorder=cfg.get('bounded_disorder',False)
        self.holdback=cfg.get('release_holdback_ms',self.grace)
        if type(self.holdback) is not int or not 0<=self.holdback<=self.grace:raise ValueError('Unsupported release holdback')
        self.precision=cfg.get('state_precision','integer')
        self.trajectory_mode=cfg.get('trajectory_mode','hopping')
        if self.trajectory_mode not in MODES:raise ValueError('Unsupported trajectory mode')
        self.trajectory_history={}
        self.trajectory_delta=cfg.get('trajectory_delta',DELTA);self.trajectory_max_gap_ms=cfg.get('trajectory_max_gap_ms',MAX_GAP_MS)
        if self.trajectory_delta not in (1.5,2.,2.5) or self.trajectory_max_gap_ms not in (10000,15000,20000):raise ValueError('Unsupported live trajectory parameters')
        if self.trajectory_mode!='raw' and (self.trajectory_delta,self.trajectory_max_gap_ms)!=(DELTA,MAX_GAP_MS):raise ValueError('Non-default live trajectory parameters require raw mode')
        if self.precision not in ('integer','continuous'):raise ValueError('Unsupported state precision')
        if self.size not in (15000,25000,35000) or self.advance not in (5000,10000) or self.minimum not in (2,3) or self.grace not in (5000,20000,35000,65000) or self.publication_policy not in ('all_matched_windows','state_change_ttl'):
            raise ValueError('Unsupported confirmed pipeline configuration')
        self.raw=defaultdict(list); self.hashes=defaultdict(list); self.raw_records=[]; self.ids=set()
        self.markers=[]; self.pending=defaultdict(deque); self.verified={}; self.latest=defaultdict(dict)
        self.changes=[]; self.closed=defaultdict(dict); self.states={}; self.ledger=[]; self.fences=[]; self.generated=[]
        self.wait_reasons={}; self.closed_identical_updates=0
        self.members=defaultdict(dict); self.prefix_max=defaultdict(list)
        self.aggregate_folds=0; self.confirmed_memberships=0; self.rejected_raw=[]

    def _identity(self, e):
        if e['run_id']!=self.tag or e['user_id'] not in self.users:
            raise ValueError('Unexpected run/user')
        return e['user_id']

    def on_raw(self, partition, offset, key, value):
        if partition!=0 or offset!=len(self.raw_records): raise ValueError('Raw partition/offset discontinuity')
        e=json.loads(value); u=self._identity(e); rows=self.raw[u]
        if key!=u.encode() or e['event_id'] in self.ids or e['source_seq']!=len(rows):
            raise ValueError('Raw identity/sequence violation')
        ts=e['timestamp']
        if type(ts) is not int or ts<0 or type(e['sent_at_ms']) is not int or type(e['scenario_onset_ms']) is not int or e['scenario_onset_ms']>ts:
            raise ValueError('Invalid source timestamps')
        for field in ('craving','stress','motivation','self_efficacy'):
            if (type(e[field]) not in ((int,) if self.precision=='integer' else (int,float))
                    or not math.isfinite(e[field]) or not 0<=e[field]<=10):
                raise ValueError('Invalid source state: '+field)
        if any(e.get(f) is None for f in LATEST_FIELDS): raise ValueError('Missing source context')
        prev=self.verified.get(u)
        if prev and (prev['terminal'] or ts<=prev['safe_time_ms']):
            self.rejected_raw.append(dict(reason='LATE_AFTER_VERIFIED_FENCE',partition=partition,offset=offset,value=e,verified_marker_id=prev['marker_id'],verified_safe_time_ms=prev['safe_time_ms']))
            raise ValueError('Raw violates previously verified fence')
        h=source_prefix_next(self.hashes[u][-1] if rows else '',offset,key,value)
        self.hashes[u].append(h); item=(0,offset,e); rows.append(item); self.ids.add(e['event_id'])
        maxima=self.prefix_max[u]; maxima.append(max(ts,maxima[-1]) if maxima else ts)
        for k in membership_keys(e,self.size,self.advance):
            if k in self.closed[u]: raise ValueError('Raw changes a closed window')
            self.members[u].setdefault(k,[]).append(item)
        self.raw_records.append({'offset':offset,'key':key.decode(),'value':e,'prefix_sha256':h})

    def on_marker(self, partition, offset, key, value):
        if partition!=0 or offset!=len(self.markers): raise ValueError('Progress partition/offset discontinuity')
        m=json.loads(value); u=self._identity(m)
        if key!=u.encode() or m['protocol']!='rev-source-progress-v1' or m['raw_topic']!=self.tag+'_raw':
            raise ValueError('Invalid marker scope')
        if fingerprint({k:v for k,v in m.items() if k!='marker_id'})!=m['marker_id']:
            raise ValueError('Invalid marker checksum')
        if type(m['count']) is not int or m['count']<1 or type(m['safe_time_ms']) is not int or type(m['terminal']) is not bool:
            raise ValueError('Invalid marker fields')
        prev=self.pending[u][-1] if self.pending[u] else self.verified.get(u)
        if m['previous_marker_id']!=(prev['marker_id'] if prev else None): raise ValueError('Broken progress chain')
        if prev and (prev['terminal'] or m['safe_time_ms']<=prev['safe_time_ms'] or
                     m['count']<prev['count'] or (m['count']==prev['count'] and not m['terminal'])):
            raise ValueError('Non-advancing marker or post-seal marker')
        self.markers.append({'offset':offset,'value':m}); self.pending[u].append(m)

    def on_change(self, partition, offset, key, value):
        if partition!=0 or offset!=len(self.changes): raise ValueError('Changelog partition/offset discontinuity')
        e=parse_message(key,value,is_ksql=True)
        if e is None: raise ValueError('Unexpected changelog tombstone')
        u=self._identity(e)
        k=(self.tag,u,int(e['window_start_ms']),int(e['window_end_ms']))
        if k[3]-k[2]!=self.size or k[2]%self.advance or not k[2]<=e['last_event_ts_ms']<k[3] or e['event_count']<1:
            raise ValueError('Malformed window')
        if k in self.closed[u]:
            if compare_windows({k:self.closed[u][k]},{k:e}): raise ValueError('Conflicting change after release')
            self.closed_identical_updates+=1
        elif u in self.verified and self.verified[u]['safe_time_ms']>k[3]+self.holdback:
            raise ValueError('Unexpected new window behind confirmed fence')
        self.changes.append({'offset':offset,'value':e})
        if k not in self.closed[u]: self.latest[u][k]=e

    def advance_ready(self, publish, now_ms):
        """One group's lag never blocks another group. publish() must ACK or raise."""
        n=0
        for u in sorted(self.users):
            while self.pending[u]:
                m=self.pending[u][0]; count=m['count']; rows=self.raw[u]
                if len(rows)<count:
                    self.wait_reasons[u]='WAITING_FOR_RAW_PREFIX'; break
                if self.hashes[u][count-1]!=m['prefix_sha256']: raise ValueError('Source prefix checksum mismatch')
                later=rows[count:]; safe=m['safe_time_ms']; max_ts=self.prefix_max[u][count-1]
                if m['terminal']:
                    if later or safe<=max_ts+self.size+self.grace: raise ValueError('Invalid terminal fence')
                elif (safe>max_ts if self.bounded_disorder else safe!=max_ts) or any(x[2]['timestamp']<=safe for x in later):
                    raise ValueError('Source progress promise violated: '+repr({'marker_id':m['marker_id'],'safe_time_ms':safe,'max_prefix_timestamp':max_ts,'late_suffix_offsets':[x[1] for x in later if x[2]['timestamp']<=safe]}))
                prev=self.verified.get(u)
                if prev and any(x[2]['timestamp']<=prev['safe_time_ms'] for x in rows[prev['count']:count]):
                    raise ValueError('New raw prefix violates earlier fence')
                # Earlier closed windows are immutable: on_raw/on_change reject
                # changes behind the last verified fence. The source promise
                # also proves that rows beyond this prefix cannot be members of
                # a window with end+release_holdback < safe. CEP grace is
                # separate: a certified prefix already establishes completeness. Retain the full raw/changelog
                # history for the independent terminal audit, not for each fold.
                closing={k:members for k,members in self.members[u].items() if safe>k[3]+self.holdback}
                if any(x[2]['source_seq']>=count for members in closing.values() for x in members):
                    raise ValueError('Window contains observations beyond verified prefix')
                expected={k:aggregate_members(k,members) for k,members in closing.items()}
                self.aggregate_folds+=len(expected)
                actual={k:v for k,v in self.latest[u].items() if safe>k[3]+self.holdback}
                problems=compare_windows(expected,actual)
                if problems:
                    self.wait_reasons[u]={'marker_id':m['marker_id'],'mismatches':problems[:8]}; break
                prior=self.closed[u]
                new=sorted(expected); t=now_ms(); self.wait_reasons.pop(u,None)
                # Store and evaluate only verified latest aggregate snapshots, in event-time order.
                state=self.states.setdefault(u,ConfirmedStateStore(self.config,self.tag,u,self.advance))
                prefix=PrefixIndex(rows[:count]) if new and self.trajectory_mode!='hopping' else None
                for k in new:
                    row=dict(actual[k]); members=closing[k]
                    context=max(members,key=lambda x:(x[2]['timestamp'],x[1])); latest=context[2]
                    changes={f:{'offset_order':row['latest_'+f],'event_time':latest[f]}
                             for f in LATEST_FIELDS if row['latest_'+f]!=latest[f]}
                    for f in LATEST_FIELDS: row['latest_'+f]=latest[f]
                    wid='rev-window:'+fingerprint(list(k)); event_ids=[x[2]['event_id'] for x in members]
                    ledger=dict(run_id=self.tag,user_id=u,source_window_id=wid,window_start_ms=k[2],window_end_ms=k[3],
                                event_count=row['event_count'],source_event_ids=event_ids,
                                context_source_event_id=latest['event_id'],context_source_offset=context[1],
                                context_differences=changes,source_scenario_onset_ms=latest['scenario_onset_ms'],
                                fence_marker_id=m['marker_id'],source_prefix_sha256=m['prefix_sha256'],
                                confirmed_at_ms=t,confirmation_trigger='TERMINAL_SEAL' if m['terminal'] else 'ONLINE_PROGRESS',all_rules=[],dominant_rule=None,aggregate=row)
                    if row['event_count']<self.minimum:
                        ledger['outcome']='LOW_COUNT_FILTERED'
                    else:
                        if self.trajectory_mode=='hopping':
                            tracker=self.trajectory_history.setdefault(u,HoppingEvidence(self.advance))
                            evidence=tracker.append(row,[x[2] for x in members])
                            result=evaluate_rules(row,self.config,state)
                        else:
                            evidence=raw_evidence(self.trajectory_mode,prefix,latest['timestamp'],delta=self.trajectory_delta,max_gap_ms=self.trajectory_max_gap_ms)
                            result=evaluate_rules(row,self.config,state,trajectory_evidence=evidence)
                        candidates={r['rule_id'] for r in result['all_candidates']} if result else set()
                        if any(v['matched']!=(rule in candidates) for rule,v in evidence.items()):
                            raise ValueError('Trajectory evidence/candidate mismatch')
                        ledger['trajectory_evidence']=evidence
                        ledger['outcome']='MATCH' if result else 'NO_MATCH'
                        if result:
                            ledger.update(dominant_rule=result['rule_id'],all_rules=[r['rule_id'] for r in result['all_candidates']])
                            if self.publication_policy=='state_change_ttl' and not state.should_emit_on_state_change(
                                    self.tag,u,result['semantic_type'],result['severity']):
                                ledger['outcome']='MATCH_SUPPRESSED_STATE'
                                self.ledger.append(ledger);prior[k]=dict(expected[k]);continue
                            eid='rev-semantic:'+fingerprint([wid,self.config_hash,result['rule_id']])
                            e=self.build_semantic(row,result)
                            e.update(semantic_event_id=eid,source_window_id=wid,fence_marker_id=m['marker_id'],
                                     source_prefix_sha256=m['prefix_sha256'],semantic_status='CONFIRMED',scheduler_eligible=True,
                                     admission_scope='REVISION_LIVE_VERIFIED_PREFIX',confirmation_scope='SINGLE_OWNER_PER_USER_PROGRESS',
                                     config_sha256=self.config_hash,source_event_ids=event_ids,
                                     source_scenario_onset_ms=latest['scenario_onset_ms'],confirmed_at_ms=t,confirmation_trigger=ledger['confirmation_trigger'],
                                     context_source_event_id=latest['event_id'],context_source_offset=context[1])
                            e['trajectory_evidence']={rule:v for rule,v in evidence.items() if v['matched']}
                            ledger.update(dominant_rule=result['rule_id'],all_rules=[r['rule_id'] for r in result['all_candidates']],semantic_event_id=eid)
                            # Preserve intended identity before external publication. Failure stops service.
                            self.ledger.append(ledger)
                            ack=publish(e)
                            self.generated.append({'value':e,'ack':ack})
                            state.update_selected_state(self.tag,u,result['semantic_type'],result['severity'])
                            prior[k]=dict(expected[k]); continue
                    self.ledger.append(ledger); prior[k]=dict(expected[k])
                for k in new:
                    self.confirmed_memberships+=len(self.members[u].pop(k))
                    del self.latest[u][k]
                self.pending[u].popleft(); self.verified[u]=m
                self.fences.append({'user_id':u,'marker_id':m['marker_id'],'count':count,'terminal':m['terminal'],
                                    'safe_time_ms':safe,'verified_at_ms':t,'new_closed_windows':len(new),
                                    'marker_emit_to_verified_ms':t-m['marker_emitted_at_ms']})
                n+=1
        return n

    def complete(self):
        return all(u in self.verified and self.verified[u]['terminal'] and not self.pending[u] for u in self.users)

    def journal_streams(self):
        return dict(raw=self.raw_records,markers=self.markers,changes=self.changes,
                    fences=self.fences,window_ledger=self.ledger,generated=self.generated)

    def status(self):
        return dict(complete=self.complete(),counts={k:len(v) for k,v in self.journal_streams().items()},
                    pending_markers=sum(len(q) for q in self.pending.values()),
                    open_windows=sum(len(v) for v in self.members.values()),
                    wait_reasons=self.wait_reasons)

    def report(self):
        return dict(scope='LIVE_INTERLEAVED_SINGLE_SOURCE_PARTITION',complete=self.complete(),
                    config_sha256=self.config_hash,publication_policy=self.publication_policy,trajectory_mode=self.trajectory_mode,grace_ms=self.grace,release_holdback_ms=self.holdback,
                    window_size_ms=self.size,window_advance_ms=self.advance,min_event_count=self.minimum,trajectory_delta=self.trajectory_delta,trajectory_max_gap_ms=self.trajectory_max_gap_ms,
                    raw=self.raw_records,markers=self.markers,changes=self.changes,fences=self.fences,rejected_raw=self.rejected_raw,
                    window_ledger=self.ledger,generated=self.generated,wait_reasons=self.wait_reasons,
                    identical_post_close_updates=self.closed_identical_updates,
                    window_verification=dict(method='incremental_open_memberships_v1',aggregate_folds=self.aggregate_folds,
                        confirmed_memberships=self.confirmed_memberships,open_windows=sum(len(v) for v in self.members.values())),
                    pending_markers={u:len(q) for u,q in self.pending.items()},
                    window_outcomes=dict(Counter(r['outcome'] for r in self.ledger)),
                    dominant_counts=dict(Counter(r['dominant_rule'] for r in self.ledger if r['dominant_rule'])),
                    candidate_counts=dict(Counter(x for r in self.ledger for x in r['all_rules'])))


def run_service(build_semantic):
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition
    tag,work,topics=upstream_scope(); report_path=work/'upstream.json'
    if report_path.exists(): raise ValueError('Refusing to restart non-durable confirmed service')
    config=json.loads((Path(__file__).parent/'config.json').read_text()); users=['user_'+str(i+1) for i in range(int(os.environ['REVISION_USERS']))]
    config['confirmed_pipeline']['publication_policy']=os.environ.get('REVISION_PUBLICATION_POLICY',config['confirmed_pipeline']['publication_policy'])
    config['confirmed_pipeline']['state_precision']=os.environ.get('REVISION_PRECISION','integer')
    config['confirmed_pipeline']['grace_ms']=1000*int(os.environ.get('REVISION_GRACE_SEC','5'))
    holdback=1000*int(os.environ.get('REVISION_RELEASE_HOLDBACK_SEC',os.environ.get('REVISION_GRACE_SEC','5')))
    if holdback!=config['confirmed_pipeline']['grace_ms']:config['confirmed_pipeline']['release_holdback_ms']=holdback
    if float(os.environ.get('REVISION_DISORDER_SEC','0'))>0:config['confirmed_pipeline']['bounded_disorder']=True
    config['confirmed_pipeline']['trajectory_mode']=os.environ.get('REVISION_TRAJECTORY_MODE','hopping')
    # Record non-default values in the hash-bound configuration; preserve default
    # config identity for historical comparisons.
    for key,default,value in (
        ('window_size_ms',25000,1000*int(os.environ.get('REVISION_WINDOW_SIZE_SEC','25'))),
        ('advance_ms',5000,1000*int(os.environ.get('REVISION_WINDOW_ADVANCE_SEC','5'))),
        ('min_event_count',2,int(os.environ.get('REVISION_MIN_EVENT_COUNT','2'))),
        ('trajectory_delta',DELTA,float(os.environ.get('REVISION_TRAJECTORY_DELTA','2'))),
        ('trajectory_max_gap_ms',MAX_GAP_MS,1000*int(os.environ.get('REVISION_TRAJECTORY_MAX_GAP_SEC','15')))):
        if value!=default or key in config['confirmed_pipeline']:config['confirmed_pipeline'][key]=value
    engine=ConfirmedPipeline(tag,users,config,build_semantic)
    write_json_atomic(report_path,engine.report())
    journal=DeltaJournal(work,'upstream',interval_sec=2)
    journal.checkpoint(engine.journal_streams(),engine.status(),force=True)
    registry_path=registry_path_for_scope(work,os.environ.get('P2_REPLAY_ALLOWLIST',str(work/'allow.json')))
    c=KafkaConsumer(bootstrap_servers=os.environ['BOOTSTRAP'],group_id=None,enable_auto_commit=False,auto_offset_reset='earliest')
    p=KafkaProducer(bootstrap_servers=os.environ['BOOTSTRAP'],acks='all',retries=3)
    tps=[TopicPartition(topics[k],0) for k in ('raw','progress','changes')]
    c.assign(tps); c.seek_to_beginning(*tps)
    lows=c.beginning_offsets(tps)
    if any(lows[tp]!=0 for tp in tps): raise ValueError('Truncated upstream topic')
    if any(c.partitions_for_topic(tp.topic)!={0} for tp in tps): raise ValueError('Unsupported upstream partition count')
    handlers={topics['raw']:engine.on_raw,topics['progress']:engine.on_marker,topics['changes']:engine.on_change}
    def publish(e):
        register_events(registry_path,[e]); ack=p.send(topics['input'],key=e['user_id'].encode(),value=canonical(e),partition=0).get(timeout=10)
        if ack.partition!=0 or ack.offset!=len(engine.generated): raise ValueError('Unexpected semantic ACK offset')
        return {'offset':ack.offset,'partition':ack.partition,'ack_epoch_ms':time.time_ns()//1_000_000}
    print('REVISION_UPSTREAM_READY',flush=True)
    error=None; reported=False
    try:
        while True:
            batch=c.poll(timeout_ms=200,max_records=500); count=0
            # Kafka ordering is guaranteed within each topic partition, not across topics.
            # Processing raw before markers is just an optimization: validation tolerates lag.
            for tp in tps:
                for msg in batch.get(tp,[]):
                    handlers[tp.topic](msg.partition,msg.offset,msg.key,msg.value); count+=1
            n=engine.advance_ready(publish,lambda:time.time_ns()//1_000_000)
            completed=engine.complete() and not reported
            journal.checkpoint(engine.journal_streams(),engine.status(),force=completed)
            if completed:
                print('REVISION_UPSTREAM_COMPLETE',len(engine.ledger),len(engine.generated),flush=True); reported=True
    except KeyboardInterrupt:
        pass
    except BaseException as e:
        error=repr(e); raise
    finally:
        journal.checkpoint(engine.journal_streams(),{**engine.status(),'error':error},force=True)
        r=engine.report(); r['error']=error; write_json_atomic(report_path,r)
        c.close(); p.close()
