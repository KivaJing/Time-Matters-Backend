"""Read-only host/container/GPU sampling for a shared experimental host.

Docker figures include all work in the selected existing containers, and GPU
figures cover the physical devices. These are not per-run attributable costs.
Sampler errors are retained and never converted to zeros. No container changes.
"""
import argparse
import csv
import json
import math
import os
import re
import subprocess
import threading
import time
from collections import defaultdict
from pathlib import Path

from revision_eval_metrics import distribution

SERVICES=('kafka','ksqldb','zookeeper','ollama_fast','ollama_full')
GPU_FIELDS=('index','name','uuid','utilization.gpu','utilization.memory','memory.used','memory.total','power.draw','temperature.gpu')


def command(args,timeout=8):
    p=subprocess.run(args,capture_output=True,text=True,timeout=timeout,check=True)
    return p.stdout


def number(value):
    try:
        x=float(str(value).strip().rstrip('%'))
        return x if math.isfinite(x) else None
    except (ValueError,TypeError):return None


def bytes_value(value):
    m=re.fullmatch(r'\s*(\d+(?:\.\d+)?)\s*(B|[kKMGT]B|[kKMGT]iB)\s*',str(value))
    if not m:return None
    unit=m[2]; powers={'B':0,'K':1,'M':2,'G':3,'T':4}
    return round(float(m[1])*(1024 if 'i' in unit else 1000)**powers[unit[0].upper()])


def parse_docker_stats(row):
    mem=row.get('MemUsage','').split('/')
    return dict(cpu_percent=number(row.get('CPUPerc')),memory_used_bytes=bytes_value(mem[0]) if mem else None,
                memory_limit_bytes=bytes_value(mem[1]) if len(mem)==2 else None,
                memory_percent=number(row.get('MemPerc')),pids=number(row.get('PIDs')),raw=row)


def discover(project):
    # Compose project + exact service labels avoid selecting similarly named labs.
    out=command(['docker','ps','--filter','label=com.docker.compose.project='+project,'--format','{{.ID}}'])
    ids=out.split()
    if not ids:raise RuntimeError('No running containers in compose project '+project)
    data=json.loads(command(['docker','inspect',*ids]))
    found=defaultdict(list)
    for c in data:
        labels=c['Config'].get('Labels') or {};service=labels.get('com.docker.compose.service')
        if labels.get('com.docker.compose.project')==project and service in SERVICES:
            found[service].append(dict(id=c['Id'],name=c['Name'].lstrip('/'),image_id=c['Image'],image=c['Config']['Image']))
    return dict(found)


def gpu_rows(output):
    result=[]
    for row in csv.reader(output.splitlines(),skipinitialspace=True):
        if len(row)!=len(GPU_FIELDS):raise ValueError('Malformed nvidia-smi row')
        result.append(dict(index=row[0].strip(),name=row[1].strip(),uuid=row[2].strip(),
                           utilization_gpu_percent=number(row[3]),utilization_memory_percent=number(row[4]),
                           memory_used_mib=number(row[5]),memory_total_mib=number(row[6]),power_w=number(row[7]),temperature_c=number(row[8])))
    return result


def host_stats():
    # Counters are cumulative; report intervals may later derive CPU utilization.
    with open('/proc/stat') as f:cpu=[int(v) for v in f.readline().split()[1:]]
    with open('/proc/meminfo') as f:mem={line.split(':',1)[0]:line.split(':',1)[1].strip() for line in f}
    return dict(cpu_ticks=cpu,logical_cpus=os.cpu_count(),memory_total_kib=int(mem['MemTotal'].split()[0]),memory_available_kib=int(mem['MemAvailable'].split()[0]))


def sample(containers):
    d=dict(epoch_ms=time.time_ns()//1000000,containers={},gpu=[],errors={})
    try:d['host']=host_stats()
    except Exception as e:d['errors']['host']=repr(e)
    try:
        ids={c['id']: (service,c) for service,cs in containers.items() for c in cs}
        if not ids:raise RuntimeError('No discovered target containers')
        out=command(['docker','stats','--no-stream','--format','{{json .}}',*ids],timeout=8)
        seen=set()
        for line in out.splitlines():
            v=json.loads(line);cid=v.get('ID',v.get('Container',''))
            matches=[full for full in ids if cid and (full.startswith(cid) or cid.startswith(full))]
            if not matches:
                matches=[full for full,(_,c) in ids.items() if v.get('Name')==c['name']]
            if len(matches)!=1:raise ValueError('Unrecognized Docker stats container: '+repr(v))
            full=matches[0];service,c=ids[full]
            d['containers'][c['name']]={'service':service,**parse_docker_stats(v)};seen.add(full)
        if seen!=set(ids):raise ValueError('Missing Docker stats containers')
    except Exception as e:d['errors']['docker']=repr(e)
    try:
        d['gpu']=gpu_rows(command(['nvidia-smi','--query-gpu='+','.join(GPU_FIELDS),'--format=csv,noheader,nounits'],timeout=5))
        if not d['gpu']:raise RuntimeError('No NVIDIA GPUs reported')
    except Exception as e:d['errors']['gpu']=repr(e)
    d['sample_end_epoch_ms']=time.time_ns()//1000000
    return d


def summarize(samples,containers):
    rows=defaultdict(lambda:defaultdict(list));gpu=defaultdict(lambda:defaultdict(list));valid_services=defaultdict(int)
    for s in samples:
        services=set()
        for name,c in s['containers'].items():
            for k in ('cpu_percent','memory_used_bytes','memory_percent'):
                if c.get(k) is not None:rows[name][k].append(c[k])
            if c.get('cpu_percent') is not None and c.get('memory_used_bytes') is not None:services.add(c['service'])
        for service in services:valid_services[service]+=1
        for g in s['gpu']:
            for k in ('utilization_gpu_percent','utilization_memory_percent','memory_used_mib','power_w'):
                if g.get(k) is not None:gpu[g['uuid']][k].append(g[k])
    n=len(samples);gpu_valid=sum(any(g['utilization_gpu_percent'] is not None and g['memory_used_mib'] is not None for g in s['gpu']) for s in samples)
    host_valid=sum('host' in s for s in samples)
    return dict(scope='SHARED_EXTERNAL_CONTAINERS_AND_HOST_GPUS_NOT_RUN_ATTRIBUTABLE',sample_count=n,
                discovered=containers,missing_services=sorted(set(SERVICES)-set(containers)),
                service_valid_samples={k:valid_services[k] for k in SERVICES},gpu_valid_samples=gpu_valid,host_valid_samples=host_valid,
                all_targets_sampled=bool(n and all(valid_services[k]>0 for k in SERVICES) and gpu_valid and host_valid),
                all_samples_complete=bool(n and all(valid_services[k]==n for k in SERVICES) and gpu_valid==n and host_valid==n),
                containers={k:{m:distribution(v) for m,v in d.items()} for k,d in rows.items()},
                gpu={k:{m:distribution(v) for m,v in d.items()} for k,d in gpu.items()},
                sample_errors=[{'epoch_ms':s['epoch_ms'],'errors':s['errors']} for s in samples if s['errors']])


class ResourceMonitor:
    def __init__(self,work,project,interval_sec=5):
        self.path=Path(work)/'external_resources.jsonl';self.interval=interval_sec;self.stop_event=threading.Event()
        self.samples=[];self.discovery_error=None;self.thread=None;self.error=None
        try:self.containers=discover(project)
        except Exception as e:self.containers={};self.discovery_error=repr(e)

    def start(self):
        def loop():
            try:
                with self.path.open('x') as f:
                    while not self.stop_event.is_set():
                        t=time.monotonic();s=sample(self.containers);self.samples.append(s)
                        f.write(json.dumps(s,allow_nan=False)+'\n');f.flush()
                        self.stop_event.wait(max(0,self.interval-(time.monotonic()-t)))
            except BaseException as e:self.error=repr(e)
        self.thread=threading.Thread(target=loop,name='revision-resource-sampler',daemon=True);self.thread.start()

    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=20)
        alive=bool(self.thread and self.thread.is_alive());samples=list(self.samples)
        return {**summarize(samples,self.containers),'discovery_error':self.discovery_error,'sampler_error':self.error,'sampler_still_running':alive}


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--probe',action='store_true',required=True);p.add_argument('--docker-project',default='kafka-cep-prototype');a=p.parse_args()
    try:cs=discover(a.docker_project)
    except Exception as e:cs={};print('DISCOVERY_ERROR',repr(e))
    s=sample(cs);print(json.dumps({'sample':s,'summary':summarize([s],cs)},indent=2))

if __name__=='__main__':main()
