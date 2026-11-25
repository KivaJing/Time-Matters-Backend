#!/usr/bin/env python3
"""Pure Python SQL/config smoke check, does not contact Kafka or ksqlDB."""
import importlib.util
import pathlib

root=pathlib.Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('p0_ksql',root/'ksqldb'/'deploy_ksql_p0.py')
mod=importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
for suffix,mode,mincount in [('changes_min1','CHANGES',1),('final_min1','FINAL',1),('final_min2','FINAL',2)]:
    cfg=mod.load_config(str(root/'ksqldb'/f'config_p0_{suffix}.json'))
    sql=mod.build_sql(cfg)
    assert f'CREATE STREAM IF NOT EXISTS raw_state_events_p0' in sql
    assert f'FROM raw_state_events_p0' in sql
    assert f'HAVING COUNT(*) >= {mincount}' in sql
    assert f'EMIT {mode};' in sql
    assert 'GRACE PERIOD 5 SECONDS' in sql
    assert 'DROP TABLE' not in sql
    assert "KAFKA_TOPIC='raw_state_events_p0'" in sql
    assert f"KAFKA_TOPIC='risk_windows_p0_{suffix}'" in sql
    print('PASS:',suffix)
print('All isolated SQL configurations are non-destructive.')
