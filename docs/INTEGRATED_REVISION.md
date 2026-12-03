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

## Revision 02: actual upstream integration and unified coverage run

The revision service entry points are now `python -m simulator.event_generator`
 and `python -m rule_engine.rule_engine` with an isolated `REVISION_RUN_TAG`.
The original entry behavior without the revision tag is retained for legacy
comparisons. Do not start the old Compose configuration from the revision
worktree: its legacy topics are incompatible with the revised downstream guards.

The controller `experiments/revision_integrated_run.py` starts the actual tracked
source, semantic engine, scheduler, Fast LLM, Full LLM and intervention modules.
It creates fresh `rev_<id>_*` Kafka topics, and the actual CEP deployer creates a
fresh ksqlDB stream and table with 25-second hopping windows, 5-second advance,
5-second explicit grace, `EMIT CHANGES`, and CEP minimum count 1. Semantic
minimum count is 2. Original rule conditions, priorities and thresholds are
unchanged. No generated service copies or historical semantic replay are used.
The query is terminated by its exact run-specific query ID after the run; topics
and metadata are retained for audit. Existing Docker services are not restarted.

One trusted source process serializes Kafka sends and interleaves independently
scheduled users. Every progress declaration follows actual raw ACKs and binds a
per-user prefix hash over serialized raw Kafka records and source offsets. The
semantic service independently verifies that prefix, and only releases windows
whose end plus grace is strictly behind the declared safe time AND whose actual
latest ksqlDB aggregate agrees with raw reconstruction. Marker arrival before
raw/changelog arrival waits; late records that violate a verified declaration,
missing offsets, changed finalized windows and malformed identities fail the run.
Each user's progress is handled independently. The final declaration explicitly
promises no further data for that user and releases remaining eligible windows.
This terminal seal is not a continuous watermark; ledger and latency rows mark
`ONLINE_PROGRESS` and `TERMINAL_SEAL` separately. Post-release identical
aggregate updates are counted, but conflicting updates fail closed. There is no
retraction of already emitted outputs if a trusted source later violates its
contract; a failed run must not be interpreted as a successful evaluation.

History is scoped to run/user, ordered by window start, and cleared on a missing
hopping step. Context is independently chosen by `(event timestamp, source offset)`
within the verified raw window, not simply last Kafka arrival. Window ledgers
record no-match, low-count, matched and optionally state-change-suppressed
windows. Publication uses the Revision 01 registry before an actual Kafka ACK.
Default coverage publication is `all_matched_windows` (as in P2-T02a), NOT the
legacy default state-change suppression. `--publication-policy state_change_ttl`
keeps the original 30-second state-change/TTL decision logic for matched-policy
comparisons; it is evaluated at actual release time. The experiment must record
which mode is used and not attribute publication-policy changes to window repair.

Run from the separate integrated worktree:

```sh
python3 experiments/test_revision_runtime.py
python3 experiments/test_revision_upstream.py
python3 experiments/revision_integrated_run.py
python3 experiments/revision_integrated_run.py --execute --bootstrap localhost:9092 --ksql-url http://localhost:8088 --timeout 120
```

Default coverage: nine users, 12 observations each, 5-second interleaved schedule,
seed 42, offsets and 0.1-second jitter; controlled R0-R8 trajectories, including
steeper/longer rising phases than the original mixed-risk simulator. The input
values are scenario fixtures rather than generated clinical observations. The
runner additionally supports the original `mixed_risk` generator with configurable
seed, offsets, interval, jitter, observation count and progress frequency, bounded
to at most 20 users and 60 steps for now. `--synchronized` removes start offsets
(use `--jitter 0` for fully synchronized planned schedules). Actual event times
are real emission timestamps; planned times are retained separately. The source
records scenario-onset timestamps, not independently established clinical risk
onsets. Reports retain raw/marker ACKs, actual CEP changelog, per-window ledger,
registered semantic publications, every downstream Kafka output, model output
audit, source hashes and lifecycle reconciliation. The coverage run requires all
nine rules as both candidate and dominant, R0 suppression, direct rule reasoning,
and at least one successful actual Fast and Full LLM execution. It does NOT
require every event or every rule to complete a backend action; drops, coalescing
and reasoner terminations are counted separately. Failed checks are retained in
`runs/rev_<id>/` rather than silently retried. Backend output is not user delivery.

**Current scope and limitations:** One fresh source partition and one changelog
partition; one trusted source and one registry writer; bounded interleaved users,
not distributed concurrent writers or arbitrary partitioning. Producer ACK and
marker sends are separate operations, not a transaction. The port deliberately
has no restart/resume semantics and is not exactly-once. Source and semantic
reports are cumulative, with per-marker reconstruction and registry reads;
this is a small correctness implementation, not a validated scaling architecture.
Formal performance tests require optimization and policy matching, not just
increasing the user count. Terminal-seal latency must not be mixed into steady
online latency without separate reporting. Both models use the original settings
(including the Fast 32-token cap and Full 5-second request age), and are not
warmed for this correctness run. Separate policy baselines, fallback admission,
score sensitivity, formal disorder/load tests, quality benchmark and confidence
intervals remain open. No changes were made to legacy rules or scheduling score.
