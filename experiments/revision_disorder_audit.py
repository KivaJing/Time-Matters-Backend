"""Independent audit of actual ACK order and the finite source's completeness claims."""
from collections import defaultdict
import statistics
from revision_runtime import canonical, fingerprint, source_prefix_next


def audit(source, up):
    bound=source.get('disorder_sec',0)*1000
    grace=source.get('grace_sec',5)*1000
    assert up.get('grace_ms',5000)==grace
    size=up.get('window_size_ms',25000);advance=up.get('window_advance_ms',5000)
    assert source.get('window_size_ms',25000)==size and source.get('window_advance_ms',5000)==advance
    assert size in (15000,25000,35000) and advance in (5000,10000)
    holdback=up.get('release_holdback_ms',grace);assert 0<=holdback<=grace
    rows=defaultdict(list); hashes=defaultdict(list); ids={}; peak=-1; lags=[]; user_late=0; peaks={}
    epoch=source['event_time_epoch_ms']
    for i,r in enumerate(source['raw']):
        e=r['value'];u=e['user_id'];ts=e['timestamp']
        assert r['offset']==i and e['source_seq']==len(rows[u]) and e['event_id'] not in ids
        if source['source_clock']=='planned':
            assert 0<=e['planned_emit_ms']-ts<=bound+1
            assert max(0,peak-ts)<=bound+1
        lags.append(max(0,peak-ts));peak=max(peak,ts)
        user_late+=int(ts<peaks.get(u,-1));peaks[u]=max(ts,peaks.get(u,-1))
        hashes[u].append(source_prefix_next(hashes[u][-1] if rows[u] else '',i,u.encode(),canonical(e)))
        rows[u].append(e);ids[e['event_id']]=e
    last={}
    for i,r in enumerate(source['markers']):
        m=r['value'];u=m['user_id'];n=m['count'];safe=m['safe_time_ms'];prefix=rows[u][:n]
        assert r['offset']==i and m['marker_id']==fingerprint({k:v for k,v in m.items() if k!='marker_id'})
        assert 0<n<=len(rows[u]) and m['prefix_sha256']==hashes[u][n-1]
        assert m['previous_marker_id']==(last[u]['marker_id'] if u in last else None)
        if u in last:assert not last[u]['terminal'] and safe>last[u]['safe_time_ms'] and n>=last[u]['count']
        assert all(e['timestamp']>safe for e in rows[u][n:])
        if m['terminal']:assert n==len(rows[u]) and safe>max(e['timestamp'] for e in prefix)+size+grace
        else:assert safe<=max(e['timestamp'] for e in prefix)
        last[u]=m
    assert set(last)==set(rows) and all(m['terminal'] for m in last.values())
    assert all(sorted(e['logical_step'] for e in es)==list(range(source['steps'])) for es in rows.values())
    # Match event-time aggregate, classification and distinct support, ignoring
    # offset ordering, absolute epoch, wall-time fields and floating fold noise.
    raw=[]; windows=[]
    emitted={r['value']['semantic_event_id']:r['value'] for r in up['generated']}
    for e in ids.values():
        raw.append([e['user_id'],e['logical_step'],e['timestamp']-epoch,e['scenario_onset_ms']-epoch,{k:v for k,v in e.items() if k not in ('user_id','logical_step','timestamp','scenario_onset_ms','source_seq','event_id','run_id','sent_at_ms','planned_emit_ms')}])
    for w in up['window_ledger']:
        a=w['aggregate']; vals={k:(round(v,8) if isinstance(v,float) else v) for k,v in a.items() if k=='event_count' or k.startswith('latest_') or k.endswith(('_avg','_min','_max'))}
        evidence={k:{'matched':v['matched'],'supports':[[ids[e]['logical_step'] for e in g] for g in v['support_event_ids']], 'values':[round(x,8) for x in v['values']]} for k,v in w.get('trajectory_evidence',{}).items()}
        selected=emitted.get(w.get('semantic_event_id')); semantic=None if selected is None else [selected['rule_id'],selected['severity'],selected['semantic_type']]
        windows.append([w['user_id'],w['window_start_ms']-epoch,w['window_end_ms']-epoch,vals,a['last_event_ts_ms']-epoch,sorted(ids[e]['logical_step'] for e in w['source_event_ids']),ids[w['context_source_event_id']]['logical_step'],w['dominant_rule'],w['all_rules'],w['outcome'],semantic,evidence])
    arrival=[[r['value']['user_id'],r['value']['logical_step'],r['value']['planned_emit_ms']-epoch] for r in source['raw']]
    delivery_delays=[r['value']['planned_emit_ms']-r['value']['timestamp'] for r in source['raw']]
    return dict(pass_=True,arrival_order_signature=fingerprint(arrival),mean_planned_delivery_delay_ms=statistics.mean(delivery_delays) if delivery_delays else None,max_planned_delivery_delay_ms=max(delivery_delays,default=0),scope='FINITE_SINGLE_OWNER_BOUNDED_DISORDER',global_late_count=sum(x>0 for x in lags),per_user_late_count=user_late,max_global_lateness_ms=max(lags,default=0),raw_count=len(ids),grace_ms=grace,release_holdback_ms=holdback,markers=len(source['markers']),raw_signature=fingerprint(sorted(raw,key=lambda v:v[:2])),window_rule_support_signature=fingerprint(sorted(windows,key=lambda v:v[:2])))
