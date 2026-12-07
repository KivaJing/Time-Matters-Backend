# Revision 06C3: parameter sensitivity, not clinical calibration

## Offline screening

The three ordered continuous sustained-risk runs (`delay0_g5`, behavioural
seeds 42–44) in the frozen 06C2 archive supply the same 2,592 observations.
Report hashes, source/upstream equality and the historical trajectory audit
are checked. The default configuration must reproduce every historical
window's aggregate, candidates, dominant rule, published severity and support.

The 19 arms comprise a 3×3 raw delta/gap factorial (1.5/2/2.5 × 10/15/20 s),
2/4-point alternatives (same endpoint delta), 15/35 s windows, 10 s advance,
minimum 3 observations, grouped ±0.5 level-threshold shifts (combined sum
±1), and two phases of deterministic stride-2 thinning. All other parameters
remain fixed. Thinning reduces the observed samples to approximately 20 s
spacing, with the original episode denominator retained; it is not a new
5 s or 15 s sampled latent trajectory. The shorter/longer window fold uses
actual raw values, not synthetic broker evidence. The alternative 10 s grid
uses the archived absolute time origin; live runs align the planned epoch
to the configured advance, so grid phase can differ.

R2/R3 coverage refers to candidate support wholly within the appropriate
simulated episode, not predictive/clinical accuracy or downstream delivery.
Window-end timing is an event-time proxy only. Two versus four points changes
the trajectory time horizon at fixed endpoint delta. Level-threshold shifts
are grouped sensitivity probes, not independently estimated optimal cutoffs.
No external clinical labels are used; scenario labels are scoring-only for
trajectory rules. All observed support is bounded by the current anchor.

## Live configuration

The runner supplies explicit research parameters to the source, isolated
ksqlDB DDL and confirmed engine. CEP retains HAVING count >= 1 so the raw
membership fold remains verifiable; the semantic minimum is applied only
at release. Source terminal markers scale with window size. The source
planned epoch is aligned to the advance. Independent terminal fold,
trajectory verification and disorder audit use the configured geometry and
parameters; default settings retain the existing semantic behaviour.

Live arms: ordered H5/H0, moderate disorder D15 G20 H20/H0, and four OAT
arms relative to ordered H0 (window 15, advance 10, minimum 3, delta 1.5).
The first three candidates substantially reduced offline offered events
while retaining trajectory coverage. Delta 1.5 is retained as a live test
of earlier trend support versus greater duplication. No joint tuning or
post hoc claim of clinical optimality. Default live trajectory point count
remains three and original non-trajectory thresholds remain fixed.

All live arms within a seed must have the same normalized raw, latent and
schedule signatures; equal semantic parameters additionally require the
same verified window/rule/support signature across holdback and disorder
controls. Different geometry/threshold arms are expected to differ in
semantic outcomes; each is independently re-evaluated from the actual
source/ledger. Report all outcomes, event-time deadlines, resource and tail
latency metrics, not only successful events. The pilot has six small live
arms (new variants and H0 controls); full has 24 matched runs across three
seeds. Pilot is gated before full, not pooled as a full-scale replicate.

Local preflight runs the actual source and confirmed engine using fake ACKs
and independent CEP folds. It checks full-size logical pairing to 06C2,
parameter readback, lifecycle upstream membership, and exact rule/support
re-evaluation, but does not validate real ksqlDB DDL execution or timing.

Sampling at 5/15 seconds with a common time-domain latent process, and any
combined final parameter configuration, are separate confirmatory tasks.
