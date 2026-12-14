# Gates: trace replay

OWNS: internal/planner/**, cmd/plansim/**

Scope: deterministic trace-derived fleet, replay, validation and bounded runtime.

- [x] G1: Synthetic replay and CLI tests cover fleet evidence, load precedence, unplaced reporting, validation, scheduling and determinism.
  CHECK: go test ./internal/planner/... ./cmd/plansim/... -count=1
  EXPECT: ok
  EVIDENCE: PASS; PowerShell -NoProfile -NonInteractive; cwd=repository root; exit=0; EXPECT matched. Scoped tests passed, then the full suite reverified them. Full-suite output SHA256=2e6702d9f933b4bcaada99e35b898b95f9b14227976d7f5dd95e0b9dc5231b2e.

- [x] G2: Private-data acceptance checks median service, every card busy share, served models and runtime.
  CHECK: go test ./cmd/plansim -run TestRealTrace -count=1 -v
  EXPECT: PASS
  EVIDENCE: PASS; PLANSIM_DATA_DIR supplied externally; PowerShell; cwd=repository root; exit=0; PASS matched. Build and both replays: 3.9117563 seconds. Service median error: 4.333%; all card errors below 0.15; no unplaced served models; no missing paired served jobs. Test output SHA256=990ae2ef813908e7b0d9f02fd2cc39f1f2f7d7931ef979ff1ad966f14b88e81a.

- [x] G3: Required repository regression and vet checks pass.
  CHECK: go test ./internal/... ./cmd/... -count=1
  EXPECT: ok
  EVIDENCE: PASS; PowerShell; cwd=repository root; exit=0; ok matched. go test ./internal/... ./cmd/... -count=1 passed all packages using an accessible short workspace TEMP path (removed afterward). Output SHA256=2e6702d9f933b4bcaada99e35b898b95f9b14227976d7f5dd95e0b9dc5231b2e.

- [x] G4: Formatting, vet, scope and non-ASCII preservation verified.
  EVIDENCE: PASS; go vet ./internal/... ./cmd/... exit=0; changed Go files pass gofmt -l; git diff --check exit=0; strict UTF-8 decode passed for all changed files; existing non-ASCII character sequences match HEAD; all 13 changed/new files are in the two allowed trees; temporary test directories removed; two complete CLI outputs are byte-identical, SHA256=651e67347c6c72b5b2b018f04cbfb83154a953b29ed806102f13663878a58323. No commit made.
