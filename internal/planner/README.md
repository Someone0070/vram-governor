# Planner shadow mode

The planner consumes a content-free snapshot and returns placements, card holds,
job order and timed actions. It performs no I/O. Admission never consumes plans.
Search minimizes makespan, then mean completion time; infeasible jobs are listed
explicitly. Card holds can follow each other in time, and never span nodes.

Search uses a deterministic work allowance targeting a 50 ms planning budget.
This is not a hard wall-clock deadline: identical inputs must produce identical
plans even when controller CPU load differs. Trusted throughput breakpoints and
their neighbors bound concurrency exploration. Unknown rates and memory fits
are not invented. The live builder uses recent answer lengths to estimate output
and accounts for work already written when estimating remaining output and KV.

Set workloads.planner.mode to off or shadow (default). Shadow coalesces admission
signals for one second on a separate wake channel. No plan action starts, stops,
loads, parks, or leases anything. Decisions live in planner_decisions (migration
0028). Scores follow exactly the captured job IDs through terminal completion,
including failures/cancellations, and survive controller restart.

GET /v1/admin/planner returns enabled state, latest decision, reasons and predicted
gain. GET /v1/admin/planner/decisions?since=<RFC3339> returns the newest 1000 matching
decisions, including actual completion time and signed prediction error in seconds.
Scores compare predicted drain with observed admission behavior; they are not
counterfactual measurements of an executed planner policy.

## Offline replay

Run:

    go run ./cmd/plansim -trace trace.jsonl -capability capability.json

Each source can instead be an admin HTTP(S) export URL. For authenticated exports,
set PLANSIM_TOKEN in the environment; it is sent only as an authorization header
and is never printed. HTTP reads have a 30-second timeout.

Replay uses trace.Arrivals for event timing and measured completion lengths for
work demand where available. Both policies see identical demand. The today policy
prefers resident capacity and otherwise the cheapest eviction, without moving
running models. Planner reevaluates on arrivals and completions. Loading and
unloading remain unavailable to work and contribute to card busy share. Queue
wait ends when prompt/decode execution starts. Busy-period durations exclude
idle gaps; overall makespan includes them. Unplaceable jobs have no queue-wait
sample and are listed separately.

The capability export contains fitted memory envelopes, not physical card totals.
Replay therefore uses the largest measured envelope per card as its conservative
fleet memory. Live shadow snapshots instead use telemetry totals/free memory.
Only exact measured card sets and runtime flags are extrapolated in context/slots;
unknown card sets remain unknown. Load tier is RAM when the live warm state proves
it; otherwise disk. Without a measurement the live builder estimates load at 30 s,
unload at 1 s, and park/resume at the existing park-watch fallback (5 s).

Tests include the 27B two-card residency trap, short-tail keep, context fit, disjoint
packing, replicas, node/card counts, deterministic input ordering, trace replay,
arrivals during loading, and shadow persistence/scoring without admission mutation.
