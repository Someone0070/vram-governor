# Phase 3a acceptance gates

- [x] G1 Planner and simulator scenario tests pass.
  CHECK: go test ./internal/planner/... ./cmd/plansim -count=1
  EXPECT: ok
- [x] G2 Shadow storage, scoring, endpoints and configuration tests pass without executing plans.
  CHECK: go test ./internal/workloads ./internal/store ./internal/api -run Planner -count=1
  EXPECT: ok
- [x] G3 Vet passes.
  CHECK: go vet ./internal/... ./cmd/...
  EXPECT: ^$
- [x] G4 Full regression suite passes.
  CHECK: go test ./internal/... ./cmd/... -count=1
  EXPECT: ok
- [x] G5 Changes are formatted, confined to allowed paths, and preserve existing non-ASCII.

Evidence: Windows, cwd E:/Anti Gravity/lbp-wt-p3; Go 1.23.4 invoked directly through Node child_process. GOTOOLCHAIN=local; TEMP/TMP used cmd/plansim/t to stay within filesystem access and Windows Unix socket path bounds. Scratch data was removed after all processes exited.

G1: exit 0; expectation matched; combined-output SHA-256 fcfdb7846510b9ee83bfc2a51ccb56bc068b7c5b26b34e957003061f0f53e996.

G2: exit 0; expectation matched; combined-output SHA-256 3255b2d49db197370e071797ca026d7a5c2c2435050d00d3c7d5835de9580f56.

G3: exit 0; expectation matched; combined-output SHA-256 e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855.

G4: exit 0; expectation matched; combined-output SHA-256 109e02cec3c36a7cdd109ef0093b6f58ede64dcb5ec190640f70f2a7076241c8.

G5: gofmt -l returned no files; git diff --check returned no findings; 0 paths outside the allowlist; all changed files round-trip UTF-8; existing non-ASCII sequences are unchanged.

5 met, 0 unmet, 0 abandoned. Search timing is a documented deterministic work allowance, not a hard wall-clock guarantee (README.md).
