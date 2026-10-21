# Gates: measured planner

OWNS: internal/planner/**, internal/workloads/*.go, internal/api/*.go, internal/store/*.go, internal/capability/*.go, web/ui/src/*, web/ui/dist/**, migrations/0032_*

Scope: distribution objectives, replica search, exploration, freed-card parameters, persistence, integration and constants audit.

- [x] G1: Synthetic behavior and affected planner integration pass.
  CHECK: go test ./internal/planner/... ./internal/capability ./internal/store ./internal/workloads ./internal/api ./cmd/plansim -run "Measured|Planner|TensorAllocation|PrefixAffinity|RAMDemand|RuntimeSpeech|Replay|TestRuntimeIdleComfyExecutorLoads27BOnThreeCards" -count=1 -timeout 60s
  EXPECT: ok
  EVIDENCE: cwd=repository root; shell=none (direct argv); Go 1.23.4 Windows; exit=0; match=true; SHA256=0b20713732e5afe011750e13db857ad37c92ea9c83543d4ceae80398958a92ba; 96 top-level tests passed.

- [x] G2: Required Go vet passes.
  CHECK: go vet ./internal/... ./cmd/...
  EXPECT: ^$
  EVIDENCE: cwd=repository root; shell=none (direct argv); exit=0; match=true; SHA256=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855.

- [ ] G3: Required full Go test suite passes.
  CHECK: go test ./internal/... ./cmd/... -count=1
  EXPECT: ok
  EVIDENCE: cwd=repository root; shell=none (direct argv); exit=1; 155 failing names, all reproduced on archived unmodified HEAD 84bdfd52976c01380eb3b7d8a4151a5cef2c94c6; no introduced failure names. Working SHA256=78f2ce81fb15c0adf10f2c80f19810343c165131248dab78ecf9b233cc39dc29; baseline SHA256=30d11702f57108f8f29c01252f265c5205775ea5fe9d117456b6555460624059. Complete names in MEASURED_PLANNER_REPORT.md.

ABANDON: G3 Full-suite success cannot be established in this Windows execution environment; unmodified HEAD reproduces the same 155 failures, including Access is denied and platform path errors. Re-run in a supported environment with the required filesystem permissions. This is an unmet acceptance gate, not a successful completion.

- [x] G4: Fleet UI rebuild passes.
  CHECK: npm run build
  CWD: web/ui
  EXPECT: built in
  EVIDENCE: cwd=web/ui; shell=none (npm CLI via Node); exit=0; match=true; SHA256=c3ce5080f83202f3bbd8564b05e96f9884247dec8e0f03bad49f419ccfe8c56f; TypeScript and Vite passed, dist rebuilt.

- [x] G5: Constants and file-integrity audit is complete.
  EVIDENCE: MEASURED_PLANNER_REPORT.md lists removed/kept numeric categories with source references. git diff --check exit=0. Allowed-path violations=0. Existing source non-ASCII character sequence differences=0. UTF-8 file writes. No commit.
