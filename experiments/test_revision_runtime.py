#!/usr/bin/env python3
"""Dependency-free unit tests of the tracked service port (fake I/O only)."""
import importlib.util
import json
import pathlib
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from revision_runtime import (LINEAGE, ROLE_TOPICS, admission_error, audit_id,
                              fingerprint, model_output_audit, read_registry,
                              register_events, validate_service_scope)


def event(eid='event-1'):
    return dict({k: k for k in LINEAGE}, semantic_event_id=eid,
                semantic_status='CONFIRMED', scheduler_eligible=True,
                severity='HIGH', semantic_type='ELEVATED_STRESS', rule_id='R6',
                evidence={'stress_avg': 8.5, 'craving_avg': 2, 'motivation_avg': 7,
                          'self_efficacy_avg': 7, 'latest_receptivity': 1},
                request_id='request-1')


def load_service(path, raw_response=None):
    """Use actual tracked module code with fake HTTP/Kafka imports; never connect."""
    kafka = types.ModuleType('kafka')
    kafka.KafkaConsumer = kafka.KafkaProducer = object
    structs = types.ModuleType('kafka.structs')
    structs.TopicPartition = structs.OffsetAndMetadata = object
    errors = types.ModuleType('kafka.errors')
    errors.NoBrokersAvailable = errors.KafkaError = RuntimeError
    requests = types.ModuleType('requests')
    calls = []
    def post(url, **kwargs):
        calls.append((url, kwargs))
        return types.SimpleNamespace(raise_for_status=lambda: None,
                                     json=lambda: {'response': raw_response,
                                                   'message': {'content': raw_response}})
    requests.post = post
    requests.Session = lambda: types.SimpleNamespace(post=post)
    modules = {'kafka': kafka, 'kafka.structs': structs, 'kafka.errors': errors,
               'requests': requests}
    spec = importlib.util.spec_from_file_location('test_service', ROOT / path)
    mod = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, modules), patch.dict('os.environ', {}, clear=True):
        spec.loader.exec_module(mod)
    return mod, calls


class RegistryTests(unittest.TestCase):
    def test_append_and_admission(self):
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / 'allow.json'
            e = event()
            register_events(p, [e]); old = read_registry(p)
            self.assertIsNone(admission_error(e, old, set()))
            e2 = event('event-2')
            self.assertEqual(admission_error(e2, old, set()), 'UNAUTHORIZED_FINGERPRINT')
            register_events(p, [e2]); new = read_registry(p)
            self.assertEqual(new[e['semantic_event_id']], old[e['semantic_event_id']])
            self.assertIsNone(admission_error(e2, new, set()))
            self.assertEqual(admission_error(e2, new, {'event-2'}), 'DUPLICATE_SEMANTIC_ID')
            self.assertEqual(admission_error(dict(e, severity='LOW'), new, set()), 'UNAUTHORIZED_FINGERPRINT')
            self.assertEqual(admission_error(dict(e, scheduler_eligible=False), new, set()), 'NOT_CONFIRMED_OR_ELIGIBLE')
    def test_conflict_and_unconfirmed_do_not_replace(self):
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / 'allow.json'; e = event()
            register_events(p, [e]); old = p.read_bytes()
            for invalid in [dict(e, severity='LOW'), dict(event('event-2'), semantic_status='PROVISIONAL'), {}]:
                with self.assertRaises(ValueError): register_events(p, [invalid])
                self.assertEqual(p.read_bytes(), old)
    def test_registry_integrity_and_audit_identity(self):
        with tempfile.TemporaryDirectory() as d:
            p = pathlib.Path(d) / 'allow.json'; p.write_text('{"event":"bogus"}')
            with self.assertRaises(ValueError): read_registry(p)
        self.assertEqual(audit_id('t',0,1,'X'), audit_id('t',0,1,'X'))
        self.assertNotEqual(audit_id('t',0,1,'X'), audit_id('t',0,1,'Y'))
        self.assertNotEqual(audit_id('t',0,1,'X'), audit_id('u',0,1,'X'))
    def test_scope_guard_all_roles(self):
        with tempfile.TemporaryDirectory() as d:
            tag = 'rev_0123456789ab'; w = pathlib.Path(d) / tag; w.mkdir()
            register_events(w / 'allow.json', [])
            for role, topics in ROLE_TOPICS.items():
                env = {k: tag+'_'+suffix for k,suffix in topics.items()}
                env.update(REVISION_RUN_TAG=tag, REVISION_WORK_DIR=str(w), GROUP_ID=tag+'_'+role,
                           P2_REPLAY_ALLOWLIST=str(w/'allow.json'), STATE_FILE=str(w/'state.json'),
                           ENABLE_DROPPED_TOPIC='true')
                self.assertEqual(validate_service_scope(role, env), tag)
                for key in topics:
                    with self.assertRaises(ValueError): validate_service_scope(role, dict(env, **{key:'semantic_events'}))
                with self.assertRaises(ValueError): validate_service_scope(role, dict(env, GROUP_ID='legacy'))
                with self.assertRaises(ValueError): validate_service_scope(role, dict(env, REVISION_RUN_TAG=''))


class ModelTests(unittest.TestCase):
    def test_raw_schema_strictness(self):
        valid = '{"urgency":75,"intervention_type":"stress_regulation"}'
        parsed = json.loads(valid)
        self.assertTrue(model_output_audit('fast', valid, parsed, None)['raw_schema_valid'])
        for raw in ['```json\n'+valid+'\n```', '{"urgency":true,"intervention_type":"none"}',
                    '{"urgency":75,"urgency":80,"intervention_type":"none"}',
                    '{"urgency":75,"intervention_type":"none","extra":1}']:
            self.assertFalse(model_output_audit('fast', raw, parsed, None)['raw_schema_valid'])
        self.assertTrue(model_output_audit('full','{"urgency":80,"decision":"INTERVENE","confidence":0.8}',{},None)['raw_schema_valid'])
        self.assertFalse(model_output_audit('full','{"urgency":80,"decision":"INTERVENE","confidence":NaN}',{},None)['raw_schema_valid'])
    def test_fast_actual_service_success_and_normalization(self):
        raw = ' {"urgency":100,"intervention_type":"craving_coping"}\n'
        mod, calls = load_service('llm_reasoner/fast_llm_reasoner.py', raw)
        out, status = mod.process_request_event(event())
        self.assertEqual(status, 'ok'); self.assertEqual(len(calls), 1)
        self.assertEqual(out['semantic_event_id'], 'event-1')
        self.assertEqual(out['intervention_type'], 'stress_regulation')
        self.assertEqual(out['model_output_audit']['semantic_guard']['before']['intervention_type'], 'craving_coping')
        audit = out['model_output_audit']
        self.assertEqual(audit['raw_model_response'], raw)
        self.assertTrue(audit['parse_success']); self.assertTrue(audit['raw_schema_valid'])
        self.assertFalse(audit['fallback_used'])
        self.assertIn('confidence', audit['normalization_changes'])
    def test_fast_recovered_json_and_fallback(self):
        raw = '```json\n{"urgency":75,"intervention_type":"stress_regulation"}\n```'
        mod, _ = load_service('llm_reasoner/fast_llm_reasoner.py', raw)
        out, status = mod.process_request_event(event())
        self.assertEqual(status,'fallback'); self.assertTrue(out['model_output_audit']['parse_success'])
        self.assertEqual(out['decision'], 'MONITOR')
        self.assertFalse(out['model_output_audit']['raw_schema_valid'])
        mod, _ = load_service('llm_reasoner/fast_llm_reasoner.py', 'invalid')
        out, status = mod.process_request_event(event())
        self.assertEqual(status,'fallback'); self.assertTrue(out['model_output_audit']['fallback_used'])
        self.assertEqual(out['model_output_audit']['raw_model_response'],'invalid')
    def test_full_actual_service_success(self):
        raw = '{"urgency":90,"decision":"INTERVENE","confidence":0.8}'
        mod, calls = load_service('llm_reasoner/llm_reasoner.py', raw)
        e = dict(event(), semantic_type='COMBINED_RELAPSE_RISK', rule_id='R1')
        out,status = mod.process_request_event(e)
        self.assertEqual(status,'ok'); self.assertEqual(len(calls),1)
        self.assertTrue(out['model_output_audit']['raw_schema_valid'])
        self.assertEqual(out['reasoning_event_id'],'p2-reasoning:event-1')
        self.assertEqual(out['decision'],'INTERVENE')
        self.assertEqual(out['intervention_type'],'craving_coping, stress_regulation')
    def test_scheduler_original_route_and_stable_request_id(self):
        mod,_ = load_service('llm_reasoner/reasoning_scheduler.py')
        e=event(); self.assertEqual(mod.choose_route_with_score(e,mod.compute_priority_score(e)), 'fast_llm')
        self.assertEqual(mod.choose_route_with_score(e,95), 'llm')
        self.assertEqual(mod.choose_route_with_score(dict(e,semantic_type='RISING_STRESS_TRAJECTORY'),92),'rule_based')
        self.assertEqual(mod.build_bypass_output(dict(e,semantic_type='LOW_RECEPTIVITY_CONTEXT'))['decision'],'SUPPRESS')
        self.assertEqual(mod.build_request_payload(e,'fast_llm')['request_id'],'p2-request:event-1')
    def test_actual_service_refuses_legacy_scope_before_network(self):
        for path in ('llm_reasoner/reasoning_scheduler.py','llm_reasoner/fast_llm_reasoner.py',
                     'llm_reasoner/llm_reasoner.py','intervention/intervention_engine.py'):
            mod,calls=load_service(path)
            with patch.dict('os.environ', {}, clear=True), self.assertRaisesRegex(ValueError, 'REVISION_RUN_TAG'):
                mod.main()
            self.assertFalse(calls)

if __name__ == '__main__': unittest.main(verbosity=2)
