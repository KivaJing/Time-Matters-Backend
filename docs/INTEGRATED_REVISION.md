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

## Revision 03: scheduler alternatives and matched full-pipeline evaluation

Actual `llm_reasoner/reasoning_scheduler.py` now reads explicit policy controls
from `llm_reasoner/scheduler_policy.py`. Default `hybrid`, dynamic routing,
rolling one-second admission and immediate rate-limit drop preserve the legacy
policy definition, while adding audit metadata. The revised service does not
use the separate P1 dispatcher or create source-code copies. The common
coverage and evaluation runner remains `experiments/revision_integrated_run.py`.

| Policy | Ready-item ordering | Coalesce | Priority filter | User cooldown |
| --- | --- | --- | --- | --- |
| `fifo` | FIFO by arrival, partition and offset | off | off | off |
| `severity_priority` | severity then FIFO | off | off | off |
| `priority_coalesce` | severity then FIFO | on | off | off |
| `hybrid` | original priority score, stable ties | on | on | on |

These are newly defined **actual-service** comparison arms, not a byte-for-byte
reproduction of the separately frozen P1 T07–T10 dispatcher. All use the same
confirmed semantic admission, R0 bypass, route functions, 100-ms ready hold,
route-specific request caps, global/per-user pending bounds, model settings,
reasoners and intervention engine. In `fixed` routing, the score for routing
is computed with zero waiting age; `dynamic` uses the flush-time score. Hybrid
queue ordering retains the full aged score in both cases. FIFO is FIFO among
ready entries, with a rate-denied entry dropped under the default experimental
admission. It is not a strict head-of-line blocking queue in the `wait` arm.
The original capacity-before-replacement check and batch cooldown semantics
are retained and should not be mistaken for an optimal scheduling design.

The `token_bucket` alternative starts each route with a bucket capacity equal
to its requests/s parameter, continuously refills at that rate using a monotonic
clock, and consumes one token per ACKed request. The `rolling` default remains
available for original-policy comparisons. Every core matrix arm uses the SAME
3/4 token-bucket budgets. The burst behavior differs from the original rolling
one-second limit; do not compare one limiter's result with the other's as if
only ordering changed.

`--denial drop` immediately drops a request for which its selected route lacks
capacity; `wait` retains it in the bounded existing pending queue, revisits it
at subsequent flushes, and expires it after `--max-wait-sec` from scheduler
receipt (default 3 seconds, observed at discrete poll/flush opportunities).
`fallback` can send a HIGH/VERY_HIGH full-route request to the fast model when
full-route budget is unavailable and fast-route capacity is available;
`fallback_wait` combines these alternatives. This is scheduler admission
fallback, **not** retry after model failure. It is an experimental policy, not
an independently validated safe intervention strategy. The Fast model cannot
express all of the Full model's decisions; model/decision quality must be
assessed before interpreting faster completion as better care.

`--evidence-weight` optionally replaces the original E/5 term with weight*E,
retaining the existing cap. Default behavior is exactly E/5. For evidence
E in [0,10], the original term is in [0,2], not [0,20]. Sensitivity arms use
multipliers 0, 0.2 and 2, without silently changing the selected default.
All model budgets, prompts, parser/normalization and rule thresholds remain
unchanged. Forced-route arms retain the R0 bypass.

Additional scheduler audit fields preserve initial proposed route/score,
flush-time preferred route, actual selected route, policy, budget-denial mode,
reason for fallback, deferred checks, scheduler queue wait (monotonic receipt
until dispatch/drop decision), and scheduler residence (receipt until output
ACK, before audit publication). Coalescing and drop identities remain as in
Revision 01. `--evaluation` separates run integrity from model completion: an
expired, fallback or dropped result is not a failed measurement if reconciled.
The coverage workload still requires all nine rules; the default correctness
run still requires successful Fast and Full paths.

For matched comparisons use `--source-clock planned`: the same deterministic
synthetic schedule is aligned to a common 5-second event-time grid relative
to each run epoch. Physical send timestamps are retained independently and
source lateness is reported. The actual broker/CEP/semantic services still run
in real time. Raw state/relative time, finalized logical window and published
semantic fingerprints must match within each seed. This matches the exogenous
trace and logical inputs, **not** exact physical scheduler arrival timing, which
can differ with system backpressure. Matrix uses all matched windows to keep
publication selection independent of the wall-clock TTL. Coverage mode with 18
users repeats each of nine controlled scenario fixtures twice; its seeds vary
arrival offsets/jitter, not the underlying controlled behavioural values. For
behavioural seed variability use `--mode mixed_risk` in later experiments.

The matrix can run sequentially in a deterministic randomized arm order:

```sh
python3 experiments/test_revision_policies.py
python3 experiments/revision_evaluation_matrix.py --suite core --seeds 42 43 44 --users 18 --synchronized
python3 experiments/revision_evaluation_matrix.py --execute --suite core --seeds 42 43 44 --users 18 --synchronized
```

The first command is fake-I/O testing. The second prints the plan; only the
third creates fresh isolated topics and runs actual services. Core has five
arms per seed (FIFO fixed, severity fixed, severity+coalescing fixed, hybrid
fixed and hybrid dynamic). The `admission`, `rate`, `evidence` and `routes`
suites use the same runner. They test drop/wait/fallback, 1/2 vs 3/4 vs 6/8
budgets, evidence weight and route-only comparisons respectively. Run these
only after inspecting the first core evidence. Optional real model warm-up
(default one call per model in the matrix) runs before the source and is
recorded separately; it uses a simple non-study JSON prompt with original
model and generation options. No warm-up outputs enter the study Kafka topics.

Reports include full per-event and severity lifecycle counts; stage delays
and conditional latency distributions separated by ONLINE_PROGRESS and
TERMINAL_SEAL; actual model results; simulator scenario onset to first backend
coping message using the physical first-observation send time; opportunities
with no coping action by end of run; and counts within 15/30/60-second
**engineering** targets. These are not clinical deadlines. The scenario
denominator includes undetected episodes and excludes baseline and the R0
low-receptivity fixture. A backend coping action is not user delivery, and
missing coping does not automatically imply a clinically incorrect decision.
A first coping output can occur after its originating scenario ends, and is
attributed using source context, not a clinical outcome assessment.

Every new report also recomputes legacy first-seen candidate and dominant
matches using the original `StateStore` and original required-field checks
on the actual revised CEP changelog, versus the confirmed ledger, plus
latest-window eligible R2/R3 triples and their terminal source steps/scenarios.
This is a matched-changelog semantic counterfactual, NOT a rerun of the full
legacy system and NOT external labels. Multiple changes (min count, update
selection, event-time ordering/context) are combined in this contrast.

The matrix writes `matrix.json`, `summary.csv`, arm logs and `archive_paths.txt`
under `runs/matrix_<id>`; each live run retains its own full `runs/rev_<id>`
evidence. It stops on the first integrity failure, source-code change or
logical-input signature mismatch; failed attempts are retained. The Python
service CPU seconds/RSS samples are only for runner-owned processes, excluding
externally running Kafka/ksqlDB/Ollama/GPU; no whole-system resource or capacity
conclusion is supported by them alone. Active-run backend throughput includes
startup alignment and drain, not just completed-event latency.

**Still bounded:** max 20 users, max 60 observations/user, one source and CEP
partition. This patch does not remove the cumulative verification and report
writing costs, validate distributed producers or crash recovery, provide the
original full-system before/after scaling runs, independently labelled LLM
quality, real load saturation, GPU/container telemetry, or revised production
Compose. Do not remove the bounds and label the result formal scalability.
The new policies and planned-source integration require real server validation;
mocked budget/flush tests do not establish runtime throughput or superiority.
