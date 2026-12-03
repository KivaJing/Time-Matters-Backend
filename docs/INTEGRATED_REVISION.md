# Integrated revision: first service-source commit

Base: `26f537fa22f0dbe2bf8374d28250375ac1675381`.

This change ports the successful T03b generated scheduler, fast reasoner,
full reasoner and intervention code to their real service paths. The original
T03b archive was compared byte-for-byte against the generated sources before
porting. The historical T03b runner itself is not modified: it deliberately
checks the original baseline and must be run from the old working tree.

## Scope

- Stable semantic, request, reasoning, intervention and audit identities;
  structured scheduler replacement/drop and downstream outcome records.
- Explicit input-offset commit in the intervention engine, after ACKs.
- A single trusted local writer can atomically append authorized event
  fingerprints to `allow.json`; the scheduler reads the current registry at
  admission. This is not a distributed authentication or recovery protocol.
- Raw model text, recovered parsed value, strict prompt-schema check,
  fallback status, normalized result and normalization differences for
  completed/fallback model output. Raw schema checks are observational and
  do not change the legacy parser, prompts or normalized decisions. A
  superseded future may have no raw-response audit in this implementation.
- Every service fails before connecting to Kafka if its explicit revision
  namespace, input/output topics, group or required state path is wrong.
  Run service modules with `python -m ...` from the revision repository root.

The original policy score/route functions, rate limits, prompt construction,
legacy parser, normalization and intervention decision functions are retained.
This commit does not implement the upstream live confirmation engine, policy
baselines in the actual scheduler, the new simulator, or revised Compose.
It is not a finished integrated pipeline. Do not start the original Compose
file from the revision worktree. Keep original running containers on the old
working tree because Compose uses `.:/app` bind mounts.

## Validation

From the revision worktree, use the existing virtual environment:

```
python experiments/test_revision_runtime.py
python experiments/revision_downstream_smoke.py --report /absolute/path/to/p2_t02a_d16d8e8bb298.json
python experiments/revision_downstream_smoke.py --report /absolute/path/to/p2_t02a_d16d8e8bb298.json --execute --bootstrap localhost:9092 --timeout 90
```

The first command is dependency-free mocked-I/O unit testing. The second is
plan-only and verifies the historical Case B report hash and actual service
syntax. The third uses the same archived seven-event workload as T03b, fresh
`rev_<12 hex characters>_*` topics and actual service modules, not generated
Python files. It shares the existing Kafka and Fast Ollama server. The Full
LLM module is compiled but not executed by this regression. The run report,
logs and registry are written under `runs/rev_<id>/`; topics are retained.
Do not treat this regression as a new independent workload measurement.

## Remaining limitations

No live multi-user raw-to-action validation, durable admission/deduplication,
exactly-once or crash-recovery guarantee. Audit and output ACKs are separate
Kafka sends, not atomic. Registry reads are cumulative, so performance must
be measured or redesigned before scaling. Unknown or invalid Kafka message
formats and all abnormal paths have not received complete runtime coverage.
The original score coefficient and request expiry semantics are not changed.
The strict model schema result is distinct from technical completion and
semantic decision quality. No evidence of actual user delivery or clinical
validity is provided by this commit.
