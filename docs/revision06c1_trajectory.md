# Revision 06C1: matched trajectory methods

Scope: R2/R3 only. Legacy hopping-window rules and the default live
configuration remain available for matched baselines. All other rules,
window length/advance/grace/minimum, scheduler policy, Semantic Guard,
source plan, and LLM models are unchanged. The actual confirmed pipeline
supports `--trajectory-mode hopping|disjoint|raw` via the integrated runner.

## Fixed engineering definitions

Each test requires three strictly increasing points with total increase
at least 2. R2 uses stress, R3 uses craving. Only verified source prefixes
are eligible. The raw and disjoint methods are anchored to the last
**event-time** observation in the confirmed window; no later observation
may contribute. The minimum of two observations per output window still
applies. Raw/disjoint trajectory evidence may extend before that output
window's start and is therefore recorded separately from window lineage.

* Hopping: the original three consecutive confirmed 25 s windows,
  advancing by 5 s; their means can reuse observations.
* Disjoint: three nonempty, nonoverlapping 10 s bins `(left,right]`,
  anchored at the latest observation. The point is the mean in a bin.
* Raw: three newest distinct timestamps ending at the anchor, with each
  successive gap at most 15 s. Each point is one observation. For equal
  timestamps choose the highest source offset as a deterministic tie
  resolution. The 15 s bound is an engineering choice for the 10 s
  nominal sampling schedule, not a clinical or calibrated threshold.

The raw and disjoint methods do not use scenario labels or episode onset
in the decision. Episode labels are only used by the independent audit
for describing where the support lies. All configured methods record
both candidate and dominant results; R0 and R1 retain higher priority.
A matching triple may support more than one overlapping output window;
therefore unique support ID groups and episode coverage are reported
separately from window candidate counts. This experiment intentionally
retains `all_matched_windows` and does not add a new dedup/admission policy.

## Offline and live comparisons

Replay the 12 archived 06B raw/progress/CEP datasets using all three
methods. Verify archived report digests, raw/marker correspondence, actual
input publication records and exact legacy hopping ledger outcomes. The
replay preloads records and does not reproduce original timing or call
Kafka/Ollama. Live matrix: 18 users, 48 observations each, 10 s nominal
spacing, 0.5 s jitter, schedule seed 2026, behavior seeds 42/43/44, continuous
sustained-risk, nine runs. The runner independently recomputes trajectory
evidence from the actual received raw records and certified markers, and
compares the aggregate and normalized raw signatures across the methods
within a seed. Semantic signatures may legitimately differ.

Report candidate and dominant window counts, unique supporting groups,
within-target episode support, cross-episode candidates, all observed
target episode denominators and missing/empty support, plus existing
lifecycle/performance metrics. This is a controlled synthetic scenario
study, not clinical sensitivity, specificity, or real delivery. Cross-
episode increases are not automatically false positives. Input sampling
frequency and bin/gap/threshold sensitivity remain separate questions.
The out-of-order unit regression establishes event-time ordering inside
a certified prefix; this is **not** a new live disorder injector or a
change to the progress/grace protocol. Do not extrapolate to late events
past a certified fence or arbitrary producer disorder.
