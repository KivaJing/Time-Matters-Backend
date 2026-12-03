#!/usr/bin/env python3
"""Recover only the known Revision 02 final-offset failure, without writes to Kafka."""
import argparse
import copy
import hashlib
import json
import pathlib
import re
from collections import defaultdict
from revision_integrated_run import (ROOT,verify_upstream,verify_audit_links,coverage_summary,
                                      reconcile,read_registry,sha)
from revision_runtime import source_prefix_next,write_json_atomic
from revision_broker_readback import make_reader,broker_bounds,read_exact
from rule_engine.window_contract import parse_message

ORIGINAL_RUNNER='19ad7730e00517511ab89a7c2b263a535aa697cfda86f87f646acdfc8b399145'


def recover(work,bootstrap):
    assert __debug__, 'Do not run with -O'
    tag=work.name
    if not re.fullmatch(r'rev_[a-f0-9]{12}',tag):raise ValueError('Unexpected run directory')
    original=work/'report.json'; output=work/'recovery_verification.json'
    if output.exists():raise FileExistsError(output)
    d=json.loads(original.read_text()); u=json.loads((work/'upstream.json').read_text()); s=json.loads((work/'source.json').read_text())
    assert d['run_id']==tag and d['scope']=='LIVE_INTERLEAVED_RAW_TO_BACKEND_CORRECTNESS'
    assert d['pass'] is False and d['error']==f"KeyError(TopicPartition(topic='{tag}_raw', partition=0))"
    assert not d.get('forced_stops') and not d.get('query_cleanup_error')
    assert d['query_termination_response'] and all(x['commandStatus']['status']=='SUCCESS' for x in d['query_termination_response'])
    assert d['source_hashes']['experiments/revision_integrated_run.py']==ORIGINAL_RUNNER
    for p,h in d['source_hashes'].items():
        if p!='experiments/revision_integrated_run.py':assert sha(ROOT/p)==h, 'Changed source: '+p
    assert set(d['topics'])==set(d['records'])|{'raw','progress','changes'}
    assert all(v==tag+'_'+k for k,v in d['topics'].items())
    result={'pass':False,'scope':'POST_RUN_READ_ONLY_BROKER_RECONCILIATION','run_id':tag,
            'original_report_sha256':sha(original),'original_error':d['error'],
            'original_report_preserved':True,'new_runtime_execution':False,
            'artifact_hashes':{n:sha(work/n) for n in ('report.json','source.json','upstream.json','allow.json')},
            'readback_counts':{}}
    c=None
    try:
        d['input']=verify_upstream(s,u,d['records'],read_registry(work/'allow.json'),d['workload']['users'],d['workload']['steps'])
        reconcile(d,require_replay=False);verify_audit_links(d);coverage_summary(d,u,d['workload']['mode'])
        c=make_reader(bootstrap)
        expected={**d['records'],'raw':u['raw'],'progress':u['markers'],'changes':u['changes']}
        before=broker_bounds(c,list(d['topics'].values()))
        prefixes=defaultdict(str)
        def raw_check(m,row):
            uid=row['value']['user_id'];assert m.key()==row['key'].encode()==uid.encode()
            prefixes[uid]=source_prefix_next(prefixes[uid],m.offset(),m.key(),m.value())
            assert prefixes[uid]==row['prefix_sha256'], 'Raw byte hash mismatch'
        def marker_check(m,row):assert m.key()==row['value']['user_id'].encode()
        for k,rows in expected.items():
            result['readback_counts'][k]=read_exact(c,d['topics'][k],rows,
                parse=(lambda key,value:parse_message(key,value,is_ksql=True)) if k=='changes' else (lambda key,value:json.loads(value)),
                check=raw_check if k=='raw' else marker_check if k=='progress' else None)
        after=broker_bounds(c,list(d['topics'].values()))
        assert before==after, 'Broker changed during recovery verification'
        assert all(sha(work/n)==h for n,h in result['artifact_hashes'].items()),'Archived artifact changed'
        result.update({k:d[k] for k in ('final_outcomes','final_by_rule','reasoner_outcomes','actions','real_fast_success','real_full_success','raw_model_schema_valid_count','model_output_count','missing_dominant_rules','missing_candidate_rules','accounting_pass','audit_offset_lineage_verified','dominant_counts','candidate_counts','latency_rows','progress_latencies') if k in d})
        result.update(broker_watermarks={k:list(v) for k,v in after.items()},window_outcomes=u['window_outcomes'],pass_=True)
        result['pass']=result.pop('pass_')
    except BaseException as e:
        result['error']=repr(e);raise
    finally:
        if c is not None:c.close()
        write_json_atomic(output,result);print('RECOVERY_REPORT',output,flush=True)
    print('REVISION_RECOVERY_PASS',result['final_outcomes'],result['reasoner_outcomes'],flush=True)

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--run-dir',type=pathlib.Path,required=True);p.add_argument('--bootstrap',default='localhost:9092');a=p.parse_args();recover(a.run_dir.resolve(),a.bootstrap)
