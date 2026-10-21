# Gates: planner OOM repair

OWNS: internal/planner/**, internal/workloads/planner*.go, cmd/controller/*.go

Scope: measured marginal termination, shared-host memory guard, bounded retained evidence, and honest production regression evidence.

- [x] G1: Synthetic marginal curves, fake cgroups, runtime refresh, and linear proposal memory checks pass.
  CHECK: go test ./internal/planner -run "TestMarginal|TestMemory" -count=1
  EXPECT: ^ok[ \t]+vram-governor/internal/planner
  EVIDENCE: OOM_ITERATOR_TESTS.json and OOM_COMPLETE_TARGETED.json; exit 0, all named assertions pass. PowerShell, E:/Anti Gravity/lbp-wt-r8, Go 1.23.4 windows/amd64.
- [x] G2: Production-shaped replay assigns every job within its derived ceiling and remains bounded over 1000 full passes.
  CHECK: go test ./internal/workloads -run TestPlannerProduction -count=1 -v
  EXPECT: ^ok[ \t]+vram-governor/internal/workloads
  EVIDENCE: OOM_FINAL_PRODUCTION.json; exit 0, 29 assigned and zero unplaced; retained heap 4666496 -> 4234936 bytes. OOM_REPORT.md has independently sampled before/after peaks.
- [ ] G3: The complete requested test suite exits zero.
  CHECK: go test ./internal/... ./cmd/... -count=1
  EXPECT: ^ok[ \t]+vram-governor/internal/workloads
  EVIDENCE: OOM_COMPLETE_TESTS.json; exit 1; 100 top-level failures, 155 names including subtests, all listed in OOM_TEST_FAILURES.md. Vet exits zero in OOM_COMPLETE_VET.json. Windows path/permission/checkpoint-root tests remain unchanged.
- [x] G4: Only authorized paths changed, source is formatted UTF-8, existing non-ASCII characters are preserved, and retained state has documented finite bounds.
  EVIDENCE: OOM_SCOPE_CHECK.json, empty gofmt -l output, zero git diff --check, and retained-state contract in OOM_REPORT.md. No commit created.
- [ ] G5: The exact 1.99 GiB production RSS event is attributed to measured incident allocations.
  EVIDENCE: The production-shaped replay peaks at 162.1 MiB before / 110.3 MiB after. The eager-pair graph can exceed 2 GiB and has been removed from production traversal, but the exact incident peak cannot be attributed without the incident snapshot/heap profile. Do not equate sampled Go heap with RSS.

ABANDON: G3 Windows sandbox denies canonical paths and checkpoint roots; the user explicitly requested listing these failures rather than working around them.
ABANDON: G5 Incident snapshot/RSS or heap evidence was not supplied; synthetic results are not proof of the kernel event's exact cause.

Ledger outcome: 3 verified, 2 handoffs. This is not a claim that the exact production OOM has been reproduced.
