"""Independent readback verification and episode-level trajectory diagnostics.
Scene labels are used only here, after the detector has emitted its evidence.
The target-episode opportunity denominator is all observed stress/craving
rising episodes, not just episodes with an eligible triple. Counts are not
clinical precision/recall. Overlapping output windows may share evidence.
"""
from collections import Counter, defaultdict
import hashlib
import json

TARGETS={'R2':('stress','stress_rising'),'R3':('craving','craving_rising')}


def verify_trajectory(up):
    mode=up['trajectory_mode']
    assert mode in ('hopping','disjoint','raw')
    minimum=up.get('min_event_count',2);advance=up.get('window_advance_ms',5000)
    size=up.get('window_size_ms',25000);delta_threshold=up.get('trajectory_delta',2.);max_gap=up.get('trajectory_max_gap_ms',15000)
    assert minimum in (2,3) and advance in (5000,10000) and size in (15000,25000,35000)
    assert delta_threshold in (1.5,2.,2.5) and max_gap in (10000,15000,20000)
    assert mode=='raw' or (delta_threshold,max_gap)==(2.,15000)
    by_user=defaultdict(list); by_id={}; markers={r['value']['marker_id']:r['value'] for r in up['markers']}
    for r in up['raw']:
        e=r['value']; assert e['event_id'] not in by_id
        by_id[e['event_id']]=e;by_user[e['user_id']].append((r['offset'],e))
    # Audit opportunity coverage against episode labels; no labels in detector.
    episodes={rule:{(e['user_id'],e['scenario_onset_ms']) for e in by_id.values() if e['scenario']==phase} for rule,(_,phase) in TARGETS.items()}
    covered=defaultdict(set); counts=defaultdict(Counter); unique=defaultdict(set); within=defaultdict(set)
    hist=defaultdict(list); aggregates=[]; emitted={x['value']['semantic_event_id']:x['value'] for x in up['generated']}
    for row in up['window_ledger']:
        u=row['user_id'];agg=row['aggregate'];start=row['window_start_ms'];anchor=agg['last_event_ts_ms'];m=markers[row['fence_marker_id']]
        assert row['window_end_ms']-start==size and start%advance==0
        assert m['user_id']==u and row['window_end_ms']+up.get('release_holdback_ms',up.get('grace_ms',5000))<m['safe_time_ms']
        assert row['source_prefix_sha256']==m['prefix_sha256']
        members=[by_id[eid] for eid in row['source_event_ids']]
        assert members and all(e['user_id']==u and e['source_seq']<m['count'] and start<=e['timestamp']<row['window_end_ms'] for e in members)
        assert anchor==max(e['timestamp'] for e in members)
        aggregates.append((u,start,row['window_end_ms'],{k:v for k,v in agg.items() if k=='event_count' or k=='last_event_ts_ms' or k.startswith('latest_') or k.endswith(('_avg','_min','_max'))}))
        if row['event_count']<minimum:
            assert 'trajectory_evidence' not in row and not set(row['all_rules'])&set(TARGETS)
            continue
        history=hist[u]
        if history and start-history[-1][0]['window_start_ms']!=advance:history.clear()
        history.append((row,members));history[:]=history[-3:]
        if mode=='hopping':
            groups=[g for _,g in history]
            reason=None if len(groups)==3 else 'INSUFFICIENT_CONTIGUOUS_WINDOWS'
        else:
            # Independently select the newest offset at each timestamp; never
            # use any source record beyond this window's certified prefix.
            ordered={}
            for offset,e in by_user[u][:m['count']]:
                if e['timestamp']<=anchor:ordered[e['timestamp']]=e
            points=[ordered[t] for t in sorted(ordered)]
            if mode=='raw':
                points=points[-3:];reason=None
                if len(points)<3:reason='INSUFFICIENT_DISTINCT_TIMESTAMPS'
                elif max(b['timestamp']-a['timestamp'] for a,b in zip(points,points[1:]))>max_gap:reason='OBSERVATION_GAP'
                groups=[] if reason else [[e] for e in points]
            else:
                groups=[[e for e in points if anchor-(3-i)*10000<e['timestamp']<=anchor-(2-i)*10000] for i in range(3)]
                reason=None if all(groups) else 'EMPTY_DISJOINT_BIN'
                if reason:groups=[]
        ev=row['trajectory_evidence'];assert set(ev)==set(TARGETS)
        for rule,(field,phase) in TARGETS.items():
            vals=[float(r['aggregate'][field+'_avg']) for r,_ in history] if mode=='hopping' else [sum(float(e[field]) for e in g)/len(g) for g in groups]
            ok=len(vals)==3 and vals[0]<vals[1]<vals[2] and vals[2]-vals[0]>=delta_threshold
            ids=[[e['event_id'] for e in g] for g in groups];ts=[[e['timestamp'] for e in g] for g in groups]
            delta=(vals[-1]-vals[0] if (len(vals)==3 if mode=='hopping' else bool(vals)) else None)
            expected=dict(method=mode,anchor_event_time_ms=anchor,values=vals,support_event_ids=ids,support_timestamps_ms=ts,delta=delta,matched=ok,unavailable_reason=reason)
            if mode=='hopping':expected['support_window_starts_ms']=[r['window_start_ms'] for r,_ in history]
            assert ev[rule]==expected,('Trajectory evidence mismatch',u,start,rule)
            assert ok==(rule in row['all_rules'])
            counts[rule]['evaluated_windows']+=1
            if reason:counts[rule]['unavailable_windows']+=1;counts[rule]['unavailable_'+reason]+=1
            if not ok:continue
            counts[rule]['candidate_windows']+=1
            counts[rule]['dominant_windows']+=int(row['dominant_rule']==rule)
            key=tuple(tuple(g) for g in ids);unique[rule].add(key)
            support=[e for g in groups for e in g]
            ep={(e['user_id'],e['scenario_onset_ms'],e['scenario']) for e in support}
            if len(ep)==1 and next(iter(ep))[2]==phase:
                counts[rule]['within_target_candidate_windows']+=1
                within[rule].add(key);episode=next(iter(ep));covered[rule].add(episode[:2])
                counts[rule]['within_target_dominant_windows']+=int(row['dominant_rule']==rule)
            if len(ep)>1:counts[rule]['cross_episode_candidate_windows']+=1
        if row['outcome']=='MATCH':
            event=emitted[row['semantic_event_id']]
            assert event['trajectory_evidence']=={k:v for k,v in ev.items() if v['matched']}
    # Normalize absolute time independently of semantic outcomes for matched arms.
    epoch=min(e['timestamp'] for e in by_id.values());normal=[]
    for u,start,end,a in aggregates:
        a['last_event_ts_ms']-=epoch;normal.append((u,start-epoch,end-epoch,a))
    signature=hashlib.sha256(json.dumps(sorted(normal,key=lambda x:(x[0],x[1])),sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
    return dict(pass_=True,mode=mode,scope='VERIFIED_TRAJECTORY_SUPPORT_NOT_CLINICAL_VALIDITY',aggregate_signature=signature,
                parameters=dict(window_size_ms=size,window_advance_ms=advance,min_event_count=minimum,trajectory_delta=delta_threshold,trajectory_max_gap_ms=max_gap),
                rules={rule:{**{k:counts[rule][k] for k in ('evaluated_windows','unavailable_windows','candidate_windows','dominant_windows','within_target_candidate_windows','within_target_dominant_windows','cross_episode_candidate_windows')},
                    'unique_candidate_supports':len(unique[rule]),'unique_within_target_supports':len(within[rule]),'target_episodes':len(episodes[rule]),
                    'target_episodes_with_within_episode_candidate':len(covered[rule]),'unavailable_reasons':{k:v for k,v in counts[rule].items() if k.startswith('unavailable_') and k!='unavailable_windows'}} for rule in TARGETS})
