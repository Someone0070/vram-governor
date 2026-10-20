# Fluid LB phase 1 acceptance

- [x] G1: Node captures one load observation per transition, with metadata and nonfatal incomplete paths.
  CHECK: go test ./internal/nodeagent -run Capability -count=1
  EXPECT: ok
- [x] G2: Pure fitting, structural scaling, OOM bounds, maxima and scoring pass synthetic checks.
  CHECK: go test ./internal/capability -count=1
  EXPECT: ok
- [x] G3: Append-only stores have parity and persist loads, scores and speeds.
  CHECK: go test ./internal/store -run Capability -count=1
  EXPECT: ok
- [x] G4: Shadow uses only prior observations; admin endpoints require admin authentication.
  CHECK: go test ./internal/api -run Capability -count=1
  EXPECT: ok
- [x] G5: Learned speed and throughput samples survive manager restart.
  CHECK: go test ./internal/workloads -run Capability -count=1
  EXPECT: ok
- [ ] G6: Calibration records import, unknown shapes skip, controller exits after import.
  CHECK: go test ./internal/capability ./internal/api -run Calibration -count=1
  EXPECT: ok
- [x] G7: Formatting and requested vet and full test suite pass.
  CHECK: go vet ./internal/... ./cmd/...
  EXPECT: ^$
- [x] G8: Full internal tests pass with identified flaky test rerun if necessary.
  CHECK: go test ./internal/... -count=1
  EXPECT: ok
- [x] G9: Manual audit confirms no placement reads the new model, edits stay in scope, no deploy edits or commit.

ABANDON: G6 The controller's private flag set is in cmd/controller/main.go:412, outside the user's allowed files. ImportCalibrationFile and cache-shape tests pass; CLI parsing and exit-after-import require a scope exception. No CLI interception or init-time workaround was added.

## Verification evidence

CWD: E:/Anti Gravity/lbp-wt-q
Toolchain: Go 1.23.4 windows/amd64
Runner: direct executable argument vectors via Node child_process; no shell interpretation.

- G1: go test ./internal/nodeagent -run Capability -count=1; exit=0; EXPECT matched=true; output SHA256=dd910aba12d2b02c316f4f990106fdcd7e0aa4140ee0fac5273fc377b1d75a1c.

- G2: go test ./internal/capability -count=1; exit=0; EXPECT matched=true; output SHA256=d771d7e3fbe9adb6a53ea54f57b7eb74aaae6d3e3501d03d526b9fcf4abee70a.

- G3: go test ./internal/store -run Capability -count=1; exit=0; EXPECT matched=true; output SHA256=e16fc9acd1803917b43828d7c3bf770b4277189976b980140e67fd8b640293f7.

- G4: go test ./internal/api -run Capability -count=1; exit=0; EXPECT matched=true; output SHA256=cf09c656856367208bc7910f62a62d2fa67b879285734048615329af0017a417.

- G5: go test ./internal/workloads -run Capability -count=1; exit=0; EXPECT matched=true; output SHA256=0193dd50152f49c982bba282ad6c6401ef0c41c97a928a8d521699126e26f4c1.

- G7: go vet ./internal/... ./cmd/...; exit=0; EXPECT matched=true; output SHA256=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855.

- G8: go test ./internal/... -count=1; exit=0; EXPECT matched=true; output SHA256=458cd72722b4751a7ce317e9053512c4946a43bf63a4e6fe9a00e2b313f5919c.

- Linux: GOOS=linux GOARCH=amd64 go build changed packages; exit=0; EXPECT matched=true; output SHA256=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855.

- G7 formatting: gofmt -l changed Go files returned no paths; exit=0.
- G9: git diff --check exited 0; only allowed paths changed; no deployment edits or commit. Fit, Fits, MaxContext, MaxSlots and ScoreLoad are only called by capability tests and admin/shadow API code, never admission or placement. Existing speed and throughput formulae are unchanged; their samples are persisted and replayed.

Measured gates: 8 met, 0 otherwise unmet, 1 abandoned for required scope handoff. G6 is not complete.
