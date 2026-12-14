# Mixed queue incident acceptance

- [x] Reproduce exact reported queue counts and card capacities with six explicit synthetic measured candidates; search has floor options/evaluations and concurrent OCR plus repartitioned 27B.
  Evidence: TestMixedQueueIncidentRepartitionsRunning27B, TestMixedQueueIncidentMeasuredPassFloor, and TestMixedQueueIncidentRetains27BWhenSwitchCostExceedsDrain pass in the final full suite.
- [x] Interrupted search cannot suppress retry through digest memoization.
  Evidence: TestPlannerBudgetStopRetriesSameSnapshot, TestPlannerInterruptedSearchDoesNotCompleteDigest and TestPlannerR13UnchangedBudgetStopRetriesSearch pass.
- [x] Admin status identifies eligible candidates, queued model counts, and every zero-evaluation reason.
  Evidence: TestMixedQueueEligibleAndQueuedModelsVisible and TestEligibleCandidatesNeverReturnSilentZeroEvaluations pass.
- [ ] Full required validation is green.
  Evidence: gofmt and vet pass; planner packages pass. Workloads has the Windows access failures and the explicitly conflicting, out-of-scope controller_efficiency_test.go expectation listed in REPORT.md. Required handoff: update that legacy assertion in an expanded file scope and rerun environment-dependent checkpoint tests with a usable checkpoint root.
- [x] Only authorized files change; existing non-ASCII is preserved; no commit.
  Evidence: git diff --name-only plus untracked file inventory matched allowed paths; existing non-ASCII character sequences compared with HEAD; gofmt -l empty.
