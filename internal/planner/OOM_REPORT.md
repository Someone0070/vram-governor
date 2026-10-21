# Planner memory repair

The controller now sets and refreshes a measured Go soft memory limit, and search terminates when its observed marginal plan gain is worth less than the measured time of another evaluation. Resource budgets remain ceilings.

## Comparable reproduction

Windows amd64, Go 1.23.4. The fixture has three cmp170 cards plus one 780m card, 12 model routers and two speech/comfy targets, a stopped instance, 25 advertised models, 200 model load observations plus runtime observations, 650 scored journal decisions, and 16 waiting plus 13 running qwen3.8-27b-q5_k_m jobs. The resident router has 16 slots. A retained 90 MiB allocation represents the reported controller baseline. Fake cgroup observations represent a 4 GiB container with 1.5 GiB currently used (approximately 2.5 GiB free). All 29 jobs must be assigned; reporting every job as unplaced does not pass.

| Measurement | Resource-only replay | Marginal-value stop |
| --- | ---: | ---: |
| Sampled peak Go heap | 169943520 bytes (162.1 MiB) | 115694504 bytes (110.3 MiB) |
| Allocated during search plus full pass | 162564904 bytes (155.0 MiB) | 16970400 bytes (16.2 MiB) |
| Search evaluations | 127 | 1 |
| Unplaced jobs | 0 | 0 |

For the resource-only comparison, ObserveImprovement temporarily returned without terminating search, and the eager pair-list implementation was still in use. The fixture inputs and runtime envelope were the same. The final implementation was restored immediately after that run, then formatted and verified again. The allocation profile includes fixture setup and the 90 MiB baseline. Its largest production search allocator was drain (97.57 MB flat), followed by assignReplicas (26.06 MB flat; 134.13 MB cumulative). The text profile is in OOM_ALLOCATION_PROFILE.txt.

A second independent stress regression derives 18,920 candidate alternatives from the reported incident size. Their disjoint-pair list would require 2,147,798,400 bytes solely for proposal structs (calculated using the measured platform struct size, excluding append capacity). The final iterator allocated 607,672 bytes under a 10,141,120-byte allowance derived from the input representation, then honored cancellation. It visits the same ranked neighborhood as the original sorted list, tested against an explicit eager replay. This eliminates the quadratic retained proposal graph even when marginal value remains positive. Ranking CPU cost is charged against the pass curve and hard ceilings.

The synthetic case does **not** reproduce the production kernel's 1.99 GiB RSS peak. Go heap and process RSS are different measurements. This proves reduced allocation pressure and bounded replay behavior, not the precise cause of that kernel event. An incident snapshot/heap profile is still needed to attribute that exact peak.

The 1,000-pass regression calls the real manager pass, forces search on every call, and retains the non-empty queue. Its simulated journal writes go outside the controller heap, as PostgreSQL writes do; retaining 1,000 full journal plans in MemoryStore would test a different persistence model. Existing MemoryStore history reads remain exercised. Final measured run:

~~~text
    planner_production_test.go:210: 1000 full passes first_alloc=6353512 last_alloc=6869800 max_alloc=7428968 retained_start=4666496 retained_end=4234936 warm_allowance=12370584
~~~

Retained heap ends below its starting value. The test also checks allocation allowances, valid complete plans, and measured cache-entry bounds on every pass.

## Implementation references

- internal/planner/marginal.go:19: gain prediction uses the observed best-plan improvement per evaluation, the observed distance since improvement, and one per-evaluation observation from the last completed pass. Cost is the greater of measured wall time per evaluation and measured seconds per allocated byte applied to the next measured evaluation size. Full snapshot/scoring/save costs contribute to the recent-pass summary. No fixed gain percentage, search depth, or operation target is introduced.
- internal/planner/proposals.go:120: production uses a lazy traversal instead of retaining every compatible candidate pair. Deterministic explicit-budget replays retain their original sorted semantics.
- internal/planner/partition_search.go:231: the first measurement tries the most promising ranked change before exact enumeration can try an empty partition. The latest complete incumbent survives termination. No proposal list is generated after termination.
- internal/planner/memory.go:31: cgroup v2 ancestors are intersected. A literal unlimited memory.max uses MemTotal; other processes consume memory.current minus process RSS. The runtime limit is capacity minus that other-process usage minus the measured outside-planning RSS peak. Saturating subtraction preserves exhausted limits.
- internal/planner/memory.go:126 and cmd/controller/main.go:40: apply debug.SetMemoryLimit synchronously at startup, refresh at the existing controller reaper cadence and at planning boundaries, and log all derived fields once per envelope change. Active planning samples cannot inflate the outside-planning baseline.
- internal/planner/memory.go:179 and internal/planner/budget.go:194: let R be the remaining soft-limit allowance, B the measured outside-planning peak, and E the measured peak allocated bytes per evaluation. The allocation fraction is R/(R+B+E); the cap is R times that fraction, intersected with host headroom and current Go-managed memory headroom. Reserve E before starting another evaluation, including the first evaluation of later passes. Active passes also observe tightened runtime ceilings.
- internal/workloads/planner_budget.go:66: evidence capacity is a previous/current observation pair for each target/model combination: 2 * max(1, targets) * max(1, models). The two endpoints are required to measure change/dispersion, not a tunable history depth. Decision reads intersect this bound with measured decoding bytes and time.
- internal/workloads/planner_history.go:82: score scatter evicts by underlying decision timestamp, including late-arriving old scores. Pending score metadata and workload history are bounded too. Capability records evict by observation timestamp, then sequence for ties.
- internal/planner/budget.go:368: KeepWithin now detaches pass pointers from returned placements, as SearchWithin already does. No snapshot or request context survives through a returned plan.

## Retained-state contract

Only these documented working sets survive a pass:

1. One latest canonical snapshot, invalidated by the digest of current nodes, jobs, targets, instances, residency transitions, capability evidence, runtime state, and disks. One latest accepted RAM plan is replaced by the next result. Their contents follow the current measured input size; no list of old snapshots/plans is kept.
2. Capability records/views, content-free workload/runtime facts, pending score identities, and scalar score evidence. Entry counts follow the target/model pair capacity above, evicting oldest underlying evidence first. In particular, no full historical decision body is retained for scoring. Inclusive cursor deduplication is bounded by the read batch.
3. Latest node disk/residency facts, replaced from the current inventories; transitions use the evidence capacity. No per-pass simulation, replica insertion cache, group, proposal list, timeline, or budget context is retained.
4. Scalar resource peaks, queue/evaluation/pass timing distributions, and the last completed improvement curve. These contain no snapshots or job slices. The process RSS baseline and evaluation-byte peaks are lifetime measured high-water marks.

## Validation

The existing TestPlannerSteersFirstAndFallsBackWhenFull used a mock that reports immediate success, although its assertion requires the first request to occupy its slot during the second admission. Suite load exposed that completion race. Its local adapter now reports running work; no production admission behavior changed. The Windows path/socket fixtures were left unchanged.

gofmt reports no unformatted changed Go files. go vet ./internal/... ./cmd/... exits zero. The targeted planner/controller regression command exits zero, including all marginal/resource tests, the quadratic proposal test, and both 1,000-pass regressions. The repaired steering fixture also passes 20 consecutive runs.

The requested full go test ./internal/... ./cmd/... -count=1 command completed with exit 1: 100 top-level tests fail (155 names including subtests) in 5 packages under Windows path/permission/checkpoint-root restrictions. OOM_TEST_FAILURES.md lists every name and representative diagnostics. No environmental test was skipped, patched, or redirected. OOM_COMPLETE_TESTS.json retains the raw output.

Formatting and non-ASCII preservation checks passed; only authorized paths changed. No commit was created. The precise production RSS peak remains an explicit evidence gap, as noted above.

Acceptance ledger: 3 verified outcomes; 2 explicit handoffs (the environment prevents an all-green full suite, and exact incident RSS attribution still lacks incident evidence). See OOM_GATES.md.
