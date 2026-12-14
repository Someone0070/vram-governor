# Gates: Fluid LB Phase 4a

OWNS: cmd/edge/**, internal/edge/**, internal/api/*.go, internal/workloads/*.go, internal/store/*.go, internal/domain/*.go, cmd/controller/*.go, migrations/0025_*, deploy/controller/vram-governor-edge.service, deploy/controller/edge.example.yaml

Scope: preserve queued and streaming inference across core restarts, retain disconnected-client answers once, and provide a deployable TLS edge.

- [x] G1: required restart, disconnect, trust, expiry and unsafe-tool cases pass with their affected regressions
  CHECK: go test ./internal/edge ./internal/api ./internal/workloads ./cmd/controller -run "TestPhase4a|TestCoreDown|TestDrainingCore|TestGenericWebsocket|TestCopySSE|TestStreamingHold|TestCoreSocket|TestCoreGraceful|TestOpenAIQueuedRequestLifetime|TestOpenAIStreamingDisconnectHolds|TestCheckpointPreemptionNewcomerCASCrash|TestResumePublicationCASFailure" -count=1 -v -timeout 120s
  EXPECT: (?:^|\n)PASS(?:\r?\n|$)
  EVIDENCE: shell=direct Go subprocess; cwd=E:/Anti Gravity/lbp-wt-r; exit=0; EXPECT=matched; 29 top-level tests passed; output-sha256=eacb31666e185248c94ad1c0968e5f60da867bfa31501d1625ca6cafa91f77fa

- [x] G2: the complete required vet check passes
  CHECK: go vet ./internal/... ./cmd/...
  EXPECT: ^$
  EVIDENCE: shell=direct Go subprocess; cwd=E:/Anti Gravity/lbp-wt-r; exit=0; EXPECT=matched; output-sha256=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855

- [ ] G3: the complete required regression suite passes
  CHECK: go test ./internal/... ./cmd/... -count=1 -timeout 8m
  EXPECT: ^ok
  EVIDENCE: shell=direct Go subprocess; cwd=E:/Anti Gravity/lbp-wt-r; exit=1; not met; 88 top-level failures reproduce against untouched HEAD; output-sha256=7598b252c53113499bff121e65a84112d2ea194a195cd6bf9361e41f91757250; every failure is named in cmd/edge/VALIDATION.md

- [x] G4: every changed Go file is formatted
  CHECK: gofmt -l cmd/controller/main.go internal/api/auth.go internal/api/config.go internal/api/native_checkpoint_e2e_test.go internal/api/openai_queue_wait_test.go internal/api/server.go internal/api/workloads_http.go internal/api/workloads_http_test.go internal/domain/workload.go internal/store/memory.go internal/workloads/manager.go cmd/controller/core_listener.go cmd/controller/core_listener_test.go cmd/edge/main.go internal/api/edge.go internal/api/edge_integration_test.go internal/api/edge_security_test.go internal/domain/edge.go internal/edge/config.go internal/edge/proxy.go internal/edge/proxy_test.go internal/store/inference.go internal/workloads/inference.go internal/workloads/inference_resume_test.go internal/workloads/inference_test.go
  EXPECT: ^$
  EVIDENCE: shell=direct gofmt subprocess; cwd=E:/Anti Gravity/lbp-wt-r; exit=0; EXPECT=matched; empty output; output-sha256=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855

- [x] G5: source scope, deployment settings and cut-over instructions are reconciled
  EVIDENCE: Allowed-path inventory checked with no violations; migration 0024 untouched; git diff --check passed; Linux/amd64 edge and controller cross-builds passed; README includes every source file and line, :8443 to :8444 cut-over, 0660 group check, and the one-time direct-client drain. No commit or deployment was made.

ABANDON: G3 Existing Windows filesystem and checkpoint fixture failures require a functioning test environment or separate out-of-scope fixes; unchanged HEAD reproduces all 88 top-level failures. This is a required validation handoff, not a passing full-suite result.
