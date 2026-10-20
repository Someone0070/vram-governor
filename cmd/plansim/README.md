# plansim

Replay a content-free production trace and compare admission policies:

    go run ./cmd/plansim -trace PATH/trace.jsonl -capability PATH/capability.json
    go run ./cmd/plansim -validate -trace PATH/trace.jsonl -capability PATH/capability.json

Both commands emit JSON. With `-validate`, the envelope contains `validation`
and `comparison`. Add `-details` for each simulated job and each paired
actual/simulated result. Default output includes every busy period, an unplaced
count and IDs, and up to five examples with reasons. An all-unplaced replay
prints its diagnostics and exits nonzero.

## Evidence

Every observed target/card-set/model combination is feasible at its observed
context envelope. Positive per-request prompt and decode rates are summarized
by medians, with aggregate curve points grouped by peak overlapping service
intervals. Cards in the trace and physical capability inventory are merged.
Runtime-local device names are resolved only through unambiguous calibration
targets that name physical GPU indices.

Capability fits generate additional feasible placements. A capability speed
observation also supports its exact recorded configuration when its regression
is unknown; this does not authorize arbitrary context or slot extrapolation.

Load costs use the first start after a target changes model, clipping the gap
at arrival to exclude idle time. Later requests sharing that load do not count
as separate measurements. Fallbacks are capability load times, same-model
measured loads, and the planner's size-scaled load estimator. Unknown load
costs remain unknown. The first observed model on each target supplies the
initial resident boundary condition; future switches pay their estimated load.

Speech, embeddings and zero-output outcomes use aggregate service-duration
medians by placement, workload type and outcome. Token services use completion
lengths and the measured rate curve. Aggregate duration/rate ratios calibrate
exports whose prompt and decode rates cover overlapping backend intervals.
This is an in-sample replay calibration, not an independent performance forecast.

## Policies and timing

Today preserves observed placement routing for served jobs and predicts timing.
Requests without observed routing use feasible candidates. Planner uses the
same fleet and cached service estimates, with bounded shared planner search
at dispatch events. Running requests are non-preemptive. Their remaining
service changes with the measured concurrency point; the planner can defer
admission when additional batching would lengthen the full drain.

The event clock advances to arrivals and completions, without polling.
Candidate generation is bounded by useful observed/configured parallelism,
not the number of historical arrivals. Search has a deterministic candidate
evaluation budget per dispatch and per event; the remaining queue uses cached
candidate scores when that budget is exhausted.

Known trace rejections before execution are preserved separately in
`trace_rejected`. They do not consume simulated cards or become unplaced
requests. Other requests lacking usable evidence are reported explicitly.

Busy periods include queueing and loading until the fleet has no outstanding
work. Card busy share is the union of service intervals; simultaneous requests
on a card count once. Validation clips simulated intervals to the actual trace
observation window. The comparison also reports whole-replay makespan, each
busy period's makespan, mean/p90 wait, switches, and card busy share.
Actual wait and service are computed from timestamps independently of predicted
timing. Missing paired jobs are explicit validation failures in the acceptance
test. Queue waits can remain inaccurate even when service and utilization
acceptance thresholds pass.

## Private acceptance and profiling

Keep exports outside the repository. In PowerShell:

    $env:PLANSIM_DATA_DIR = 'E:/path/to/private-exports'
    go test ./cmd/plansim -run TestRealTrace -count=1 -v

The test is skipped without the environment variable. It checks both policies
for unplaced requests belonging to served models, validates today's median
service within 25% and each card busy share within 0.15, checks all three
cmp170 cards, and enforces a two-minute runtime for fleet construction and
both replays.

To profile without leaving a test binary or private-derived artifacts in the
repository:

    go test ./cmd/plansim -run TestRealTrace -count=1 -cpuprofile "$env:TEMP/plansim-cpu.pprof" -o "$env:TEMP/plansim.test.exe"
    go tool pprof -top "$env:TEMP/plansim-cpu.pprof"
