# Revision 06C2 — bounded arrival disorder, grace and certified release

Scope: finite, trusted, single-owner source, single-partition research topics. This is not a distributed watermark protocol, an exactly-once protocol or clinical validity evaluation. The original deployed containers and topics are not altered.

## Implementation

- Preserve logical observation timestamps and episode onset, while actually delaying the per-record physical Kafka send. The source's per-user `source_seq` now means ACK order, not logical step. `logical_step` retains behavioural order. Delay is uniform on [0, bound], with an independently initialized RNG and recorded seed. Each behaviour seed has a different delay realization; for a given seed and delay bound the arrival schedule is identical across grace/holdback arms.
- At each progress marker, a finite source with unsent records limits its safe time to the lesser of the maximum ACKed event timestamp and one millisecond before its earliest unsent event timestamp. Only strictly increasing markers are sent. The terminal marker certifies all ACKed records and a safe time beyond the last event plus window size and CEP grace. The consumer verifies raw prefix hashes, chain, count, scope, safe-time upper bound and suffix obligations. A late observation contradicting a verified fence records the rejected raw record and fails closed. It does not silently drop it and claim successful evaluation.
- ksqlDB grace accepts 5, 20, 35 or 65 seconds; ordinary live runs require the requested disorder bound to be no greater than grace. For the zero-holdback arm, window closure requires safe time strictly greater than window end and still requires the independently folded expected aggregate to match the real CEP changelog. Future raw at or below safe is prohibited. CEP grace and the additional confirmation holdback are separate. Default holdback equals grace, preserving the prior behavior. The old 25s/5s hopping window and minimum count 2 are unchanged. The T3 detector uses verified raw event times.
- The independent audit checks prefix promises against the complete actual source, compares logical input and normalized window membership, event-time context, aggregates (rounded to eight decimal places to remove floating fold noise), all candidate/dominant rules, selected rule/severity/type, and trajectory support. Actual arrival order is checked across matched grace/holdback arms. Changes to normalized results fail the matrix and retain evidence. Timing, backend actions, coalescing, and model outputs need not be identical. Physical-arrival and simulated event-time-onset latencies are recorded separately.

## Experiments

Three behaviour seeds (42,43,44); schedule seed 2026. Each formal run has 18 users, 48 observations/user, nominal interval 10 s and jitter 0.5 s, sustained-risk continuous workload, T3 raw trajectory, all matched windows, existing guarded hybrid backend. All arms use the same per-seed logical source and independent random delay schedule. Pilot uses three users and 12 steps, seed 42, four profiles; it is not a formal replication.

| Profile | Delay bound (s) | CEP grace (s) | Confirmation holdback (s) |
|---|---:|---:|---:|
| delay0_g5 | 0 | 5 | 5 |
| delay0_g65 | 0 | 65 | 65 |
| delay5_g65 | 5 | 65 | 65 |
| delay15_g20 | 15 | 20 | 20 |
| delay15_g65 | 15 | 65 | 65 |
| delay30_g35 | 30 | 35 | 35 |
| delay30_g65 | 30 | 65 | 65 |
| delay60_g65 | 60 | 65 | 65 |
| delay60_g65_h0 | 60 | 65 | 0 |

Fixed-grace arms isolate delay; matched delay15 and delay30 arms compare joint grace/holdback settings; ordered arms establish conservative waiting cost. The final pair fixes both arrival schedule and CEP grace and isolates confirmation holdback. At 5s delivery bound, 10s sampling means that per-user order will usually remain ordered; report global and per-user lateness separately. The bound is an imposed delivery-delay bound, not an assertion that all records are that late.

The isolated real negative/positive control sends four records in event-time order 0, 60, 5, 90 seconds to fresh topics. The old 5s grace should omit the late record's five window memberships; the 65s grace should retain all. The actual broker records are read back; the actual ConfirmedPipeline consumes the snapshots locally. In the negative case terminal certification must fail and no semantic event may be captured. There is no downstream publication in this probe. Unexpected CEP results are preserved and fail the control rather than being classified as success. The bounded live suite is distinct from this deliberately unsafe control.

Run `bash experiments/run_revision06c2.sh pilot` first. The full command is `bash experiments/run_revision06c2.sh full`. Both verify the 06C1 frozen archive, run local regressions and full-size simulated preflight against historical 06C1 T3 ordered runs, execute the isolated live probe, run live matrix, and archive attempted data. Simulated preflight uses fake ACKs and independent folds, not a live Kafka or model result. The full matrix is not complete until the actual server returns its verified result.
