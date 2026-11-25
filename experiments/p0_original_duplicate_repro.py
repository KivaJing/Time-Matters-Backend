#!/usr/bin/env python3
"""Reproduce the old first-seen duplicate behavior without Kafka."""
import sys
from pathlib import Path
repo=Path.cwd()
if not (repo/'rule_engine'/'state_store.py').is_file():
    raise SystemExit('Run this script from the root of ~/kafka-cep-prototype')
sys.path.insert(0,str(repo/'rule_engine'))
from state_store import StateStore
s = StateStore({'rule_engine': {'history_window_size':5}})
base={'run_id':'p0_test','user_id':'p0_user','window_start_ms':10000,'window_end_ms':35000}
e1={**base,'event_count':1,'stress_avg':5.0}
e3={**base,'event_count':3,'stress_avg':7.67}
first=s.is_duplicate(e1)
later=s.is_duplicate(e3)
print('first update treated as duplicate?', first)
print('later corrected aggregate treated as duplicate?', later)
if first or not later:
    raise SystemExit('Old behavior did not reproduce as expected; inspect code/version')
print('CONFIRMED ORIGINAL DEFECT: old code would ignore final aggregate if CHANGES were used')
