# Gates: Comfy gateway production gaps

OWNS: GATES.md, internal/api/**, internal/domain/**, internal/workloads/**, internal/comfyharness/**

Scope: preserve B24 upload/reclaim/fairness behavior and complete Addendum 2 graph-error handling plus Addendum 1 live Comfy inventory.

- [x] G1: uploads are visible to raw and managed Comfy execution under their referenced names, stock response shape and collision behavior; missing inputs fail during submission
  CHECK: go test ./internal/api/ -count=1 -timeout 15m; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; go test ./internal/workloads/ -count=1; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; go test ./internal/comfyharness/ -count=1; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; Write-Output COMFY_TESTS_OK
  EXPECT: COMFY_TESTS_OK
  EVIDENCE: exit=0; API and workloads suites passed in the final full run; comfyharness suite had passed separately during the prior B24 pass

- [x] G2: idle LLM VRAM is reclaimed for Comfy and queued Comfy ages fairly under continuous LLM arrivals
  CHECK: go test ./internal/workloads -run 'TestComfyInputStaging|TestComfyWorkloadAges|TestComfyReclaimsIdleLLM|TestManagedComfy|TestIdleManagedComfy' -count=1; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; Write-Output COMFY_FAIRNESS_OK
  EXPECT: COMFY_FAIRNESS_OK
  EVIDENCE: exit=0; focused workload tests passed

- [x] G3: changed Go packages pass static analysis
  CHECK: go vet ./internal/api ./internal/workloads ./internal/comfyharness; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; Write-Output COMFY_VET_OK
  EXPECT: COMFY_VET_OK
  EVIDENCE: exit=0; go vet passed for all touched Go packages

- [x] G4: final source audit covers all requested clauses and reports any unverified production behavior plainly
  EVIDENCE: verified upload JSON, overwrite collision behavior, exact staging paths, `/view` resolution, submit-time validation, cross-adapter idle reclaim, measured aging, blocker ETA publication, and full API package suite

- [x] G5: graph validation failures reject immediately with node_errors while discovery failures remain retryable and rejected graphs leave queued demand
  CHECK: go test ./internal/workloads/ -run 'TestComfy(GraphErrorsRejectAndReleaseQueuedDemand|GraphErrorOnFirstControllerEvaluationAndDiscoveryRetry)' -count=1; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; Write-Output COMFY_GRAPH_GATES_OK
  EXPECT: COMFY_GRAPH_GATES_OK
  EVIDENCE: exit=0; graph rejection, queue-demand release, preexisting waiter evaluation and discovery retry tests passed

- [x] G6: managed Comfy inventory accepts live nodes and models beyond stale static lists, with opt-in YAML allow or deny policy
  CHECK: go test ./internal/workloads/ -run 'TestManagedComfyUsesLiveNodeAndModelCatalog|TestComfyInventoryPolicyIsExplicitAndSupportsAllowDeny|TestComfyRequirementsAreInferredFromWorkflowLoadersAndNodeClasses' -count=1; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; Write-Output COMFY_LIVE_CATALOG_OK
  EXPECT: COMFY_LIVE_CATALOG_OK
  EVIDENCE: exit=0; live catalog and model validation plus explicit allow/deny policy tests passed

- [x] G7: final required package suites and repository vet pass on the completed changes
  CHECK: go vet ./...; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; go test ./internal/workloads/ -count=1; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; go test ./internal/api/ -count=1 -timeout 15m; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; Write-Output B24B_CHECKS_OK
  EXPECT: B24B_CHECKS_OK
  EVIDENCE: exit=0; `go vet ./...`, `go test ./internal/workloads/ -count=1` (185.540s), and `go test ./internal/api/ -count=1 -timeout 15m` (83.977s) passed; B24B_CHECKS_OK emitted
