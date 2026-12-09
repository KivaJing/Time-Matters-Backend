"""Finite, single-owner source with ACKed per-user progress. Real interleaved sends.
Not a distributed producer protocol. Emission or grid-aligned planned event time;
actual send timestamps remain separate in both modes.
"""
import heapq
import os
import random
import time
from collections import defaultdict
from revision_runtime import (canonical, fingerprint, upstream_scope,
                              source_prefix_next, progress_marker, write_json_atomic, DeltaJournal)


def coverage_state(index, step):
    """Controlled trajectories, not sampled clinical observations."""
    s = dict(craving=2, stress=2, motivation=8, self_efficacy=8,
             strategy_use=3, receptivity=1, is_moving=0, in_meeting=0, location_type='home')
    # Start with baseline, transition to risk in step 3. Rising cases deliberately
    # use a steeper and longer trajectory than legacy mixed_risk; thresholds unchanged.
    if step >= 3:
        if index == 0: s['receptivity'] = 0
        elif index == 1: s.update(craving=9, stress=9, motivation=2, self_efficacy=2)
        elif index == 2: s['stress'] = min(9, 2+2*(step-2))
        elif index == 3: s['craving'] = min(9, 2+2*(step-2))
        elif index == 4: s['craving'] = 9
        elif index == 5: s['craving'] = 8 if step <= 5 else 2
        elif index == 6: s['stress'] = 8
        elif index == 7: s['motivation'] = 3
        elif index == 8: s['self_efficacy'] = 3
    return ('baseline' if step < 3 else 'coverage_R'+str(index)), s


def schedule(users, steps, interval, jitter, seed, offsets, common_sampling=False):
    if users < 1 or steps < 1 or interval <= 0 or not 0 <= jitter < interval/2:
        raise ValueError('Invalid source schedule')
    plan=[]
    for u in range(users):
        rng=random.Random(seed*1000003+u)
        offset=rng.uniform(0, 10 if common_sampling else interval) if offsets else 0.
        for step in range(steps):
            delay=offset+step*interval+(rng.uniform(-jitter,jitter) if step else 0.)
            plan.append((delay,u,step))
    return sorted(plan)


def disorder_plan(plan, bound_sec, seed):
    """Deterministic bounded delivery delays; event timestamps remain unchanged."""
    if not 0 <= bound_sec <= 60:
        raise ValueError('Unsupported disorder bound')
    rng=random.Random(seed)
    return sorted((t+rng.uniform(0,bound_sec),t,u,step) for t,u,step in plan)


def sustained_plan(steps, rng, generators):
    """Synthetic heterogeneous episodes. Durations and intensity vary independently
    of the detector; no rejection sampling or threshold-dependent selection.
    Reuses legacy scenario functions, extending their time domain.
    """
    result=[]
    # Persistent individual variation and episode-specific duration; baseline
    # first, then randomly permuted risk episodes, then repeat with recovery.
    bias={k:rng.uniform(-0.7,0.7) for k in ('craving','stress','motivation','self_efficacy')}
    pace=rng.uniform(0.8,1.2)
    while len(result)<steps:
        risks=['stress_rising','craving_rising','relapse_risk','low_motivation']
        rng.shuffle(risks)
        for scenario in ['baseline']+risks:
            duration=rng.randint(4,7) if scenario=='baseline' else rng.randint(6,10)
            for j in range(duration):
                fn=generators[scenario]
                state=fn(rng) if scenario=='baseline' else fn((j+1)*pace,rng)
                for k,v in bias.items():state[k]=max(0.,min(10.,state[k]+v))
                # Context is independent of phase intensity. Preserve existing
                # adverse context, add occasional non-receptive observations.
                if rng.random()<0.08:state['receptivity']=0
                result.append((scenario,state))
                if len(result)==steps:return result
    return result


def sample_latent(knots, interval):
    """10-second knots, linear risk variables within episodes; left-held context.
    Include both endpoints. Scene changes occur at the original knot times.
    """
    horizon = (len(knots)-1)*10
    if interval not in (5,10,15) or horizon % interval:
        raise ValueError('Sampling interval must divide latent horizon')
    samples=[]; onsets=[]; onset=0
    knot_onsets=[]
    for j,(scene,_) in enumerate(knots):
        if j==0 or scene!=knots[j-1][0]: onset=j*10
        knot_onsets.append(onset)
    for t in range(0,horizon+1,int(interval)):
        j=t//10; scene,state=knots[j]; state=dict(state)
        if t%10 and j+1<len(knots) and knots[j+1][0]==scene:
            f=(t%10)/10
            for k in ('craving','stress','motivation','self_efficacy'):
                state[k]=(1-f)*state[k]+f*knots[j+1][1][k]
        samples.append((scene,state)); onsets.append(knot_onsets[j])
    return samples,onsets


def send_ack(producer, topic, key, value):
    acks=[]; errors=[]
    def callback(err,msg):
        if err: errors.append(str(err))
        else: acks.append((msg.topic(),msg.partition(),msg.offset()))
    producer.produce(topic,key=key,value=value,partition=0,on_delivery=callback)
    remaining=producer.flush(15)
    if remaining or errors or len(acks)!=1 or acks[0][:2]!=(topic,0):
        raise RuntimeError('Unconfirmed Kafka write '+repr((topic,remaining,errors,acks)))
    return acks[0][2]


def run_source(make_event, mixed_risk_state, stable_seed, generators):
    from confluent_kafka import Producer
    tag,work,topics=upstream_scope()
    # Never resume a partially completed source session: no recovery protocol.
    report_path=work/'source.json'
    if report_path.exists(): raise ValueError('Refusing source restart')
    users=int(os.environ['REVISION_USERS']); steps=int(os.environ['REVISION_STEPS'])
    interval=float(os.environ['REVISION_INTERVAL_SEC']); jitter=float(os.environ['REVISION_JITTER_SEC'])
    seed=int(os.environ['BASE_SEED']); offsets=os.environ['REVISION_OFFSETS']=='1'
    mode=os.environ['REVISION_MODE']; precision=os.environ.get('REVISION_PRECISION','integer'); behavior_seed=int(os.environ.get('REVISION_BEHAVIOR_SEED',str(seed))); every=int(os.environ.get('REVISION_FENCE_EVERY','1'))
    clock=os.environ.get('REVISION_SOURCE_CLOCK','emission')
    if clock not in ('emission','planned'): raise ValueError('Invalid source clock')
    if precision not in ('integer','continuous'): raise ValueError('Invalid precision')
    if mode not in ('coverage','mixed_risk','sustained_risk') or (mode=='coverage' and users%9!=0) or every<1:
        raise ValueError('Invalid revision source mode/fence frequency')
    common=os.environ.get('REVISION_COMMON_SAMPLING','0')=='1'
    if common and (mode!='sustained_risk' or clock!='planned' or jitter!=0 or precision!='continuous' or interval not in (5,10,15) or (steps-1)*interval%30):
        raise ValueError('Invalid common sampling design')
    plan=schedule(users,steps,interval,jitter,seed,offsets,common)
    disorder=float(os.environ.get('REVISION_DISORDER_SEC','0'))
    grace=int(os.environ.get('REVISION_GRACE_SEC','5'))
    window_size_ms=1000*int(os.environ.get('REVISION_WINDOW_SIZE_SEC','25'))
    window_advance_ms=1000*int(os.environ.get('REVISION_WINDOW_ADVANCE_SEC','5'))
    if window_size_ms not in (15000,25000,35000) or window_advance_ms not in (5000,10000):
        raise ValueError('Unsupported source window configuration')
    if disorder and (clock!='planned' or grace<disorder):
        raise ValueError('Disorder requires planned timestamps and grace >= bound')
    disorder_seed=int(os.environ.get('REVISION_DISORDER_SEED',str(seed*1000003+behavior_seed+91273)))
    delivery=disorder_plan(plan,disorder,disorder_seed)
    remaining=defaultdict(set)
    for t,i,step in plan:remaining[i].add(round(t*1000))
    if any(len(v)!=steps for v in remaining.values()):raise ValueError('Duplicate planned timestamp')
    report=dict(pass_=False,scope='SINGLE_OWNER_INTERLEAVED_SOURCE',raw=[],markers=[],
                users=users,steps=steps,interval_sec=interval,jitter_sec=jitter,seed=seed,offsets=offsets,mode=mode,source_clock=clock,precision=precision,behavior_seed=behavior_seed)
    write_json_atomic(report_path,report)
    journal=DeltaJournal(work,'source',interval_sec=2)
    def checkpoint(force=False):
        journal.checkpoint({k:report[k] for k in ('raw','markers')},
                           {'complete':report['pass_'],'error':report.get('error')},force=force)
    checkpoint(True)
    p=Producer({'bootstrap.servers':os.environ['BOOTSTRAP'],'acks':'all',
                'enable.idempotence':True,'message.timeout.ms':12000,'linger.ms':0})
    counts=defaultdict(int); hashes=defaultdict(str); previous=defaultdict(lambda:None)
    last_time={}; last_scenario={}; onset={}; rngs={i:random.Random(stable_seed('user_'+str(i+1),behavior_seed)) for i in range(users)}
    trajectories={}; latent={}; sampled_onsets={}
    for i in range(users):
        if common:
            latent[i]=sustained_plan(int((steps-1)*interval/10)+1,rngs[i],generators)
            trajectories[i],sampled_onsets[i]=sample_latent(latent[i],interval)
        elif mode=='sustained_risk':
            trajectories[i]=sustained_plan(steps,rngs[i],generators)
        elif mode=='coverage':
            trajectories[i]=[coverage_state(i%9,step) for step in range(steps)]
        else:
            trajectories[i]=[mixed_risk_state(step,rngs[i]) for step in range(steps)]
    report.update(disorder_sec=disorder,grace_sec=grace,disorder_seed=disorder_seed,delivery_plan_sha256=fingerprint(delivery),
                  window_size_ms=window_size_ms,window_advance_ms=window_advance_ms)
    logical_onsets={}
    for t,i,step in plan:
        scenario=trajectories[i][step][0]
        if common:logical_onsets[i,step]=round((t-step*interval+sampled_onsets[i][step])*1000)
        elif step==0 or trajectories[i][step-1][0]!=scenario:logical_onsets[i,step]=round(t*1000)
        else:logical_onsets[i,step]=logical_onsets[i,step-1]
    report['latent_trajectory_sha256']=fingerprint(latent if common else trajectories)
    if common:
        report['common_sampling']=True
        report['latent_knots']=latent
        report['latent_horizon_sec']=(steps-1)*interval
    report['planned_schedule_sha256']=fingerprint(plan)
    start=time.monotonic(); epoch=time.time_ns()//1_000_000
    if clock=='planned':
        # Align the synthetic event-time grid across independent matched runs.
        # Source sends are still paced by real monotonic wall-clock time.
        aligned=(epoch//window_advance_ms+1)*window_advance_ms
        start+=(aligned-epoch)/1000
        epoch=aligned
    report['event_time_epoch_ms']=epoch
    last_safe={}
    def marker(user, safe, terminal=False):
        if user in last_safe and safe<=last_safe[user]:return
        last_safe[user]=safe
        m=progress_marker(tag,user,counts[user],hashes[user],previous[user],safe,terminal,time.time_ns()//1_000_000)
        off=send_ack(p,topics['progress'],user.encode(),canonical(m))
        previous[user]=m['marker_id']; report['markers'].append({'offset':off,'value':m,'ack_epoch_ms':time.time_ns()//1_000_000})
    try:
        for arrival,delay,i,step in delivery:
            time.sleep(max(0,start+arrival-time.monotonic()))
            user='user_'+str(i+1)
            scenario,state=trajectories[i][step]
            e=make_event(user,state,scenario,step,precision=precision)
            if common: e['logical_minutes_per_step']=5*interval/10
            if clock=='planned': e['timestamp']=epoch+round(delay*1000)
            ts=e['timestamp']
            if not disorder and ts<=last_time.get(user,-1): raise RuntimeError('Non-increasing source event time')
            if last_scenario.get(user)!=scenario: onset[user]=ts
            last_scenario[user]=scenario
            e.update(run_id=tag,source_seq=counts[user],scenario_onset_ms=epoch+logical_onsets[i,step] if clock=='planned' else onset[user],
                     planned_emit_ms=epoch+round(arrival*1000),
                     event_id=fingerprint([tag,user,step]))
            key=user.encode(); value=canonical(e); off=send_ack(p,topics['raw'],key,value)
            if off!=len(report['raw']): raise RuntimeError('Raw offset discontinuity')
            hashes[user]=source_prefix_next(hashes[user],off,key,value); counts[user]+=1; last_time[user]=max(ts,last_time.get(user,-1)); remaining[i].remove(round(delay*1000))
            report['raw'].append({'offset':off,'value':e,'ack_epoch_ms':time.time_ns()//1_000_000})
            if counts[user]%every==0 or not remaining[i]:
                safe=min(last_time[user],epoch+min(remaining[i])-1) if disorder and remaining[i] else last_time[user]
                marker(user,safe)
            if not remaining[i]: marker(user,last_time[user]+window_size_ms+grace*1000+1,True)
            # Append only newly ACKed records, not the complete history.
            checkpoint()
        report['pass_']=True
    except BaseException as e:
        report['error']=repr(e); raise
    finally:
        checkpoint(True)
        write_json_atomic(report_path,report)
    print('REVISION_SOURCE_COMPLETE',len(report['raw']),len(report['markers']),flush=True)
