# Measured planner implementation and verification

Baseline: unmodified HEAD 84bdfd52976c01380eb3b7d8a4151a5cef2c94c6, archived outside the working tree before comparison. Windows, Go 1.23.4. The system command helper failed at setup; commands ran through the local Node tool with an isolated writable Go cache.

## Changes

- internal/planner/partition_search.go:111: replica partition alternatives, node-local groups, measured compute allowance, exact enumeration when affordable and local improvements otherwise.
- internal/planner/objective.go:145: expected gain/loss including reversal cost; throughput compares expected finish, latency sums mean and p90 TTFT and completion.
- internal/planner/objective.go:166: one-trial normal-posterior information value using measured prediction noise against switch cost and expected slowdown; cheap UCB proposal ranking prevents a small compute budget being exhausted on individual moves before replica splits, over remaining queue plus measured arrivals.
- internal/capability/distribution.go:6: counts, spread, pooling and uncertainty propagation; raw capability/live results feed the next plan.
- internal/workloads/instance_parameters.go:12: freed total capacity minus measured overhead; tensor allocation refines from comparable measured card bandwidth.
- internal/planner/fleet.go:163: contexts from actual queue shapes; slots from feasible memory endpoints and observed concurrency curves; measured runtime flags include MTP.
- internal/api/planner.go:72 and web/ui/src/fleet.tsx:20: runtime objective-only POST, persisted JSON settings, GET, config and Fleet toggle. No schema migration needed because planner_runtime already stores JSON.

## Estimation assumptions and practical limits

Positive speed distributions use lognormal moment matching; finish comparisons use normal moment approximations. A singleton has maximum-entropy positive scatter at its measured mean. Unobserved switch phases have zero phase observations and an explicit uncertain prior scaled by measured process-loading time, rather than a fabricated fixed duration. Older scalar capability exports remain deterministic replay inputs without fabricated counts. Aggregate curves supersede transfer priors as measurements arrive. These are stated statistical models; this change does not prove the models against a live physical fleet. Full-history aggregation can be costly on a very large installation.

## Constants audit

| Disposition | Constants / former policy | Reason / replacement | Source |
|---|---|---|---|
| Removed | Search allowance 16 / 2000 / 200000; nominal 50 ms target | Measured queue-change interval divided by measured planning evaluation cost; exact subset enumeration if its state space fits; otherwise improving partition/replica neighborhoods. | internal/planner/objective.go:230 |
| Removed | Replay budgets 256 and 32 | Replay invokes the same search machinery; no independent fixed replay allowance. | internal/planner/sim/records.go:374 |
| Removed | 20% fallback; 20-score minimum; 50-score history cap; 1000-row training fallback | All scored successful decisions contribute common-bias-free median scatter, its spread and count; distributions price expected loss. | internal/workloads/planner_executor.go:147 |
| Removed | 5 aggregate samples; learnedSpeedMinSamples (3); trusted curve gate and fixed staleness window | First live or durable sample contributes immediately, with its count and scatter. | internal/workloads/planner_estimates.go:9 |
| Removed | Three consecutive action failures shadow an entire model | Failure counts remain observations; a count cannot disable all healthy replicas of that model. Explicit operator live/shadow controls remain. | internal/workloads/planner_executor.go:731 |
| Removed | 30 s planner facts TTL; seven-day runtime history; curveStale request-size window | Facts are reread; duration and size statistics use available evidence; arrival decay derives its half-life from observed interarrival gaps. | internal/planner/arrival.go:12 |
| Removed | RAM horizon 300 s; disk 500 MiB/s; RAM 3 GiB/s; missing model size 1 GiB | Use observed gaps or observation exposure and measured load transfer. Missing load evidence has no invented cache benefit. | internal/planner/ram.go:90 |
| Removed | DefaultReservedOutputTokens; prompt bytes / 4; replay output 512 | Use explicit request bounds, observed output sizes and measured token/byte ratios; unknown work remains explicit. | internal/workloads/planner_snapshot.go:102 |
| Removed | Unload 1 s; park/resume parkLatency0; runtime stop 1 s | Use phase observations. Unobserved phases use an explicit zero-observation positive-duration prior scaled by measured loading time, carrying that scale uncertainty; an unknown scale remains unknown. | internal/planner/switch_cost.go:13 |
| Removed | Always choose the smallest fitting card count; one placement per model | Search simultaneous disjoint replicas, different models, node-local partitions and cross-node replica alternatives by the active objective. | internal/planner/partition_search.go:111 |
| Removed | Implicit slot fallback 1 and ideal batching efficiency 1 | Slots come from advertised/measured capacity and memory fit to queue shapes; measured concurrency points and feasible endpoints determine options. No unmeasured linear batching gain. Explicit scalar replay inputs retain their supplied efficiency. | internal/planner/fleet.go:163 |
| Removed | Rounding +0.999; objective/drain epsilons 1e-7; drain/replay epsilons 1e-8; replay service floor .000001 | Use Ceil, exact event exhaustion and Nextafter representable time boundaries; compare computed objectives directly. | internal/planner/drain.go:52 |
| Removed | Capability confidence .35 / .75 / .03 / .99 and fixed context ceiling 1<<30 | Confidence derives from sample count and observed residual; zero-growth searches use the machine integer range. Three regression coefficients still require identifiable matrix rank. | internal/capability/model.go:167 |
| Kept | 0, 1, -1; adjacent-index increments; powers of 2 for subsets; median divisor 2 | Algebraic identities, positive-support boundaries, empty/no-observation states, unknown/not-found sentinels, enumeration and median arithmetic. They do not tune placement behavior. | internal/planner/partition_search.go:175 |
| Kept | .5 median; .9 p90; Gaussian 2, sqrt(2), pi; Ln2; n-1 and n+1 | Statistical definitions and the requested p90 objective. Mean/p90 TTFT/completion are summed in seconds. Normal/lognormal moment matching and maximum-entropy positive priors are explicit modeling assumptions, not confidence cutoffs. | internal/planner/objective.go:22 |
| Kept | Evidence identifiers 1/2/3/4; ParseFloat 64; SHA-256; digest ID slice 16; accelerator suffix offsets | Provenance enums, IEEE precision, encoding and identifier syntax, not policy parameters. | internal/planner/estimates.go:94 |
| Kept | 1024 / 1<<20 / 1<<30 unit conversions; UI history count 20; admin JSON/read limits | Binary unit definitions and presentation/protocol bounds. The history display limit never caps training or search. | internal/workloads/planner_status.go:22 |
| Removed | Capability least-squares numerical tolerances 1e-9 and -1e-6 | Use the representable ULP of the measured matrix row and physical nonnegative coefficient constraints. Three coefficients remain the dimensionality of the regression, not a sample policy. | internal/capability/model.go:95 |
| Kept | Default objective throughput; default control mode shadow; runtime opt-in | Throughput is the user-selected objective. Control mode and runtime opt-in preserve execution authorization, not optimization policy. | internal/workloads/planner.go:51 |
| Kept | Numbers in tests and documentation examples | Synthetic measurements, physical capacities, expected results, or explanatory examples; production decisions do not read them. | internal/planner/measured_test.go:29 |
| Removed | Disk-only 2000 evaluation allowance; 1e-7 fetch gain cutoff | Disk alternatives use M2 partition/replica neighborhoods and measured evaluation allowance; the same expected gain/loss rule compares with the optimized no-fetch plan. Each fetched model must finish strictly sooner. | internal/planner/disk.go:273 |
| Removed | Disk resume floor 0.001 s | Remaining bytes times the measured inverse-throughput distribution; a fully copied partial has zero remaining transfer time. | internal/planner/disk.go:233 |
| Removed | Disk throughput EWMA 0.5 / 0.5; deterministic transfer predictions | Persist pooled sample mean, scatter and count from observed reads/copies. Transfer duration uses positive lognormal inverse moments and contributes correlated per-node transfer risk to the objective. Legacy scalar reports/ledgers have zero observed sample count and explicit maximum-entropy positive scatter; absent throughput stays unavailable. | internal/nodeagent/model_disk.go:649; internal/planner/objective.go:86 |
| Removed | Disk snapshot facts TTL 30 s | Inventory is fenced to the current controller session and node liveness. Once invalidated, a fresh authenticated report is required, including after reconnection. No performance freshness cutoff. | internal/workloads/planner_snapshot.go:389 |
| Removed | Disk demand protection threshold of one expected arrival | Any positive measured arrival rate over a positive observed horizon protects the file; current queued demand, pins, loaded files and the final advertised copy remain protected. Cold files without measured demand remain eligible for eviction. | internal/workloads/disk.go:89 |
| Kept | Disk 4 MiB bootstrap read; 1 MiB copy buffer and identity edge hashes; 1<<62 eviction enumeration sentinel | Measurement I/O bound, buffer size, identity protocol and request-to-enumerate sentinel; none supplies a throughput, duration or optimization budget. | internal/nodeagent/model_disk.go |
| Kept | Disk desired-state lease 30 s, accepted lease 1..120 s; command expiry/refresh timers; admin disk stale display 30 s | Bounded execution authority, protocol transport and presentation. The snapshot/search no longer uses the display age as a placement policy. Operator reserve bytes and off/shadow/live controls remain safety constraints. | internal/workloads/disk.go; internal/api/disk.go |

## Rebase integration on main

The disk tier from cc1f13f and resume-wait behavior from 17e9213 are retained. Fetch and eviction actions are scheduled inside the M2 evaluator; the same node/model transfer serves disjoint card replicas, copies serialize per node, and reserve/eviction protection is shared. Fetch readiness delays load and any displaced resident release. Running jobs are not reassigned to a fetching copy. The optimized no-fetch partition plan is the counterfactual; transfers must pass expected gain/loss and the fetched model must finish sooner. Throughput and latency both use this path. Combined admin updates persist disk mode and objective together, without partial writes on invalid settings.

Conflict resolutions:

- internal/api/config.go:62,205: retain independent disk mode and objective fields, defaults and validation.
- internal/api/planner.go:81,110: accept both settings, preserve omitted values, validate and save together.
- internal/planner/search.go:133,458: keep fetch/evict readiness and card-release scheduling plus M2 first-token/objective evaluation; remove the superseded search entry point in favor of partition_search.go.
- internal/planner/types.go:50,108: placements retain Fetch and measured distributions; snapshots retain Disks and objective/measurement evidence.
- internal/store/planner_executor.go:19: persist DiskMode and Objective in the same runtime JSON.
- internal/workloads/planner.go:19,81: retain disk state and measured planning state; runtime updates preserve both settings, steering and failure observations.
- internal/workloads/planner_executor.go:17,38,271,726: restoration, steering and action completion preserve disk mode and objective.
- internal/workloads/planner_snapshot.go:389,436: attach and fence disk inventory, honor disk off, then retain evaluation/queue/scatter/cache evidence.
- internal/workloads/planner_status.go:15: expose disk_mode and objective together.

Test preservation and expectation changes:

- The merge directly adjusts only TestDiskAttachReachabilityThroughputAndResume: legacy scalar throughput has unidentified scatter, so expected full/resumed transfer means change from 10/5 seconds to 20/10 seconds. All reachability, resume and missing-throughput assertions remain.
- Existing M2 adjustments retained from its commit: TestRAMDemandFallbackUsesMeasuredFileSizes becomes TestRAMDemandMissingLoadEvidenceDoesNotInventSpeed (no fabricated cache benefit); TestPlannerBigContextSmallestFit becomes TestPlannerBigContextUsesExpectedFinish (objective replaces smallest fit); TestPlannerThreeFailuresAutomaticallyShadowModel becomes TestPlannerFailureCountsDoNotDisableHealthyReplicas; TestPlannerThreeActualLoadFailuresReturnToShadow becomes TestPlannerActualLoadFailuresPreserveWorkingReplicas (observed failures cannot globally disable replicas); TestPlannerStrictGainMarginAndStartupRestoresSteering becomes TestPlannerExpectedGainAndStartupRestoresSteering (expected utility replaces fixed margin).
- Other M2 fixture/assertion updates retained: TestRAMDemandPlanAttributionAndMeasuredMedian compares measured work without inventing cache savings; TestPlannerCapabilityFitWarmCostsAndAggregateSpeed supplies observed curve counts; TestPlannerCombinedCurveRequiresMeasurements keeps sparse observations with counts; TestReplayArrivalDuringLoadPreservesPaidSwitch supplies its aggregate concurrency curve; TestPlannerRuntimeAdminPersistsAndFleetShowsIt additionally checks objective persistence.
- Main retains its resume test update from 17e9213: TestPhase4bNodeLossExhaustsDifferentPlacements becomes TestPhase4bNodeLossWaitsForDifferentPlacements, retaining exhaustion after measured recovery/probe evidence. runtime_resume_test.go is unchanged from main. All other test entry points from both sides remain.
- Added merged regression coverage: TestMeasuredDiskPartitionReplicasShareFetch (both objectives), TestMeasuredDiskTransferScatterPricesRisk, TestMeasuredDiskCompletedPartialHasNoDurationFloor, TestModelDiskThroughputPoolsMeasuredSamples, TestPlannerCombinedDiskObjectiveUpdate and TestDiskSnapshotLivenessInvalidationRequiresNewReport.

Final rebase validation (revalidated 2026-10-21T02:08:38.690Z): gofmt and both requested vet commands pass. The final full suite exits 1 with exactly the same 155 named failures below (no added or missing failure names). All merged regression tests pass. The test-entry-point audit retains every test from both sides after the six documented legitimate renames. Detailed results and every failure name are recorded in MEASURED_REBASE_VERIFICATION.json.

Rebase completion is blocked by the workspace permissions: git add cannot create E:/Anti Gravity/Load_Balancer_Plus/.git/worktrees/lbp-wt-m1/index.lock (Permission denied). Only E:/Anti Gravity/lbp-wt-m1 is writable, while the common Git directory is outside it. No new commit was created; the conflict markers are resolved in files, but the index still has unmerged entries and rebase --continue cannot proceed. Completion requires this worktree to have write access to its actual common Git directory, then staging the resolved changes and continuing the existing rebase. The known Windows failure names are the same list below; no socket/temp-path workarounds are introduced.

## Verification before rebase

- gofmt: all changed Go files formatted.
- go vet ./internal/... ./cmd/...: exit 0.
- Acceptance tests: exit 0; 96 top-level tests (115 including subtests) passed, including measured 6-card 3+3 versus 1x6 outcomes, one-evaluation replica search, specialization, multi-node replicas, exploration long/short queues, live learning, distribution change rule, freed-card allocation with mapped overheads, objective config/POST/restart persistence, latency residency, and replay/stream integration.
- npm run build in web/ui: exit 0 (TypeScript and Vite); dist rebuilt.
- go test ./internal/... ./cmd/... -count=1: exit 1. The full-suite gate is unmet. The final post-overhead-mapping run has exactly 155 named failing tests/subtests. The archived unmodified HEAD has exactly the same 155 names; there are no added or missing failure names.

The failures include Windows path and access limitations (for example TestProductionCheckpointOrderAndKVReuse reports llamacpp_checkpoint_test.go:103: Access is denied on both trees). WSL distribution enumeration also returns E_ACCESSDENIED. No files in the failing out-of-scope runtime/harness packages were changed. The task is not reported as fully validated.

## Named full-suite failures reproduced on unmodified HEAD

### vram-governor/internal/api

- `TestHTTPAdapterNodeCommandCheckpointContinuationE2E`
- `TestNativeCheckpointNormalCompletionReleasesDurableSlot`
- `TestNativeCheckpointPublicStreamIgnoresDuplicateDoneAndPostDoneContent`
- `TestNativeCheckpointPublicStreamMissingDoneFailsWithoutSuccess`
- `TestNativeNodeCheckpointResumedExplicitCancelSignsCancelAndRelease`
- `TestOpenAIPublicCheckpointPolicyMatrix`

### vram-governor/internal/comfyharness

- `TestComfyDiscoveryHonorsParentDeadline`
- `TestComfyDiscoveryLeavesSharedClientUnchanged`
- `TestComfyDiscoveryObjectInfoPreservesSchema`
- `TestComfyDiscoveryRejectsBaseURLComponents`
- `TestComfyDiscoveryRejectsBaseURLComponents/http://comfy.invalid/base#fragment/object_info`
- `TestComfyDiscoveryRejectsBaseURLComponents/http://comfy.invalid/base#fragment/system_stats`
- `TestComfyDiscoveryRejectsBaseURLComponents/http://comfy.invalid/base?/object_info`
- `TestComfyDiscoveryRejectsBaseURLComponents/http://comfy.invalid/base?/system_stats`
- `TestComfyDiscoveryRejectsBaseURLComponents/http://comfy.invalid/base?token=private/object_info`
- `TestComfyDiscoveryRejectsBaseURLComponents/http://comfy.invalid/base?token=private/system_stats`
- `TestComfyDiscoveryRejectsBaseURLComponents/http://user:secret@comfy.invalid/base/object_info`
- `TestComfyDiscoveryRejectsBaseURLComponents/http://user:secret@comfy.invalid/base/system_stats`
- `TestComfyDiscoveryRejectsInvalidJSON`
- `TestComfyDiscoveryRejectsInvalidJSON/payload-1`
- `TestComfyDiscoveryRejectsInvalidJSON/payload-2`
- `TestComfyDiscoveryRejectsInvalidJSON/payload-26`
- `TestComfyDiscoveryRejectsInvalidJSON/payload-3`
- `TestComfyDiscoveryRejectsInvalidJSON/payload-4`
- `TestComfyDiscoveryRejectsInvalidJSON/payload-4#01`
- `TestComfyDiscoveryRejectsInvalidJSON/payload-8`
- `TestComfyDiscoveryRejectsNon2xx`
- `TestComfyDiscoveryRejectsOversizedBodies`
- `TestComfyDiscoveryRejectsOversizedBodies//object_info`
- `TestComfyDiscoveryRejectsOversizedBodies//system_stats`
- `TestComfyDiscoveryRejectsQueryBodyAndUnsupportedRoutes`
- `TestComfyDiscoveryRejectsRedirectWithoutFollowing`
- `TestComfyDiscoveryRequiresAuthorization`
- `TestComfyDiscoverySystemStatsPreservesDeviceStats`
- `TestComfyDiscoveryUsesBoundedRequestContext`
- `TestComfyDiscoveryUsesFixedBackendPathAndIsolatesCredentials`
- `TestComfyDiscoveryUsesFixedBackendPathAndIsolatesCredentials//object_info`
- `TestComfyDiscoveryUsesFixedBackendPathAndIsolatesCredentials//system_stats`
- `TestManagedComfyAcceptedThenServerErrorIsNeverResubmitted`
- `TestManagedComfyCancelCommitFailureIsNotAcknowledged`
- `TestManagedComfyCancelConfirmsBackendStop`
- `TestManagedComfyCancelDoesNotInterruptExactRunningPrompt`
- `TestManagedComfyCancelDuringAcceptancePreservesUncertainCustody`
- `TestManagedComfyCancelProvesStopAfterRestartWhenComfyIdle`
- `TestManagedComfyCheckpointCommitFailureStaysUncertain`
- `TestManagedComfyCheckpointReferenceIsFreshPerEpoch`
- `TestManagedComfyChunkCommitFailureIsNotAcknowledgedOrRepeated`
- `TestManagedComfyExecutionErrorFailsWithComfyReason`
- `TestManagedComfyExecutionErrorFailsWithComfyReason/completed=false`
- `TestManagedComfyExecutionErrorFailsWithComfyReason/completed=true`
- `TestManagedComfyLostPromptResponseIsNeverResubmitted`
- `TestManagedComfyMalformedQueueOrHistoryCannotConfirmCancel`
- `TestManagedComfyMalformedQueueOrHistoryCannotConfirmCancel/invalid-exact-history`
- `TestManagedComfyMalformedQueueOrHistoryCannotConfirmCancel/malformed-tuple`
- `TestManagedComfyMalformedQueueOrHistoryCannotConfirmCancel/missing-arrays`
- `TestManagedComfyMalformedQueueOrHistoryCannotConfirmCancel/null-running`
- `TestManagedComfyMalformedQueueOrHistoryCannotConfirmCancel/present-nonterminal-history`
- `TestManagedComfyNearQuotaAcceptedSnapshotRecoversAndDeduplicates`
- `TestManagedComfyPayloadMismatchCannotResumeIdempotencyKey`
- `TestManagedComfyPromptValidationRejectionFails`
- `TestManagedComfyRejectsConcurrentStateOwner`
- `TestManagedComfyRejectsCorruptDurableSnapshot`
- `TestManagedComfyRequiresAuthorization`
- `TestManagedComfyRestartFailsUnconfirmedRun`
- `TestManagedComfyResumePersistFailureRollsBackMemory`
- `TestManagedComfySafeBoundaryAndResume`
- `TestManagedComfyStateBudgetCannotAcknowledgeUnrecoverableSnapshot`
- `TestManagedComfyStateOwnerLockReleasesAfterAbruptExit`
- `TestManagedComfyStopTimeoutStaysUncertain`
- `TestManagedComfySubmissionIntentFaultPreventsPromptPost`
- `TestManagedComfyUnrecognizedBadRequestStaysUncertain`
- `TestManagedComfyUpgradesLegacyTerminalStateWithoutPayloadHash`
- `TestManagedComfyYieldAndResume`
- `TestReclaimNeverClaimsColdWithoutMeasuringIt`
- `TestReclaimRefusesWhileComfyHasWork`
- `TestReclaimReportsMeasuredColdStateWithTheFence`

### vram-governor/internal/nodeagent

- `TestCapabilityExactlyOnePerTransition`
- `TestCommandProcessorCheckpointPhaseFenceSequenceAndReplay`
- `TestDiscoverAdaptersCleanProofBootstrapReleasesSlotAndSurvivesRebuild`
- `TestDurableCheckpointProofIssuanceAcceptsFreshExerciseAfterExpiry`
- `TestGenerateProductionCheckpointProofManagedLifecycleAndDiscovery`
- `TestInstanceAdvertisementAlwaysUsesFullTargetID`
- `TestInstanceAdvertisementUsesCompanionCards`
- `TestInstanceGatewayAdvertisementAndOff`
- `TestInstanceGatewayFlushesBeforeUpstreamFinishes`
- `TestInstanceGatewayRoutingAndStates`
- `TestInstanceGatewaySharesListenerAcrossInstances`
- `TestInstanceLedgerChecksumAndCancelBeforeStart`
- `TestInstanceLedgerIgnoresOldRelayFields`
- `TestInstanceRefusesResidentAndLoadingRouters`
- `TestInstanceResolvesDevicesAndProportionalSplit`
- `TestInstanceSnapshotCannotBlockHeartbeatWriter`
- `TestLiveHandleAllEightResidencyActionsDurableMatrix`
- `TestLiveHandleAllEightResidencyActionsDurableMatrix/cleanup_warm_model`
- `TestLiveHandleAllEightResidencyActionsDurableMatrix/demote_model`
- `TestLiveHandleAllEightResidencyActionsDurableMatrix/offload_model`
- `TestLiveHandleAllEightResidencyActionsDurableMatrix/protect_warm_model`
- `TestLiveHandleAllEightResidencyActionsDurableMatrix/reverify_warm_model`
- `TestLiveHandleAllEightResidencyActionsDurableMatrix/warm_model`
- `TestLiveHandleCanonicalResidencyQueryMatrixAllActions`
- `TestLiveHandleCanonicalResidencyQueryMatrixAllActions/demote_model/warm_ram`
- `TestLiveHandleCanonicalResidencyQueryMatrixAllActions/offload_model/warm_ram`
- `TestLiveHandleCanonicalResidencyQueryMatrixAllActions/protect_warm_model/warm_ram`
- `TestLiveHandleCanonicalResidencyQueryMatrixAllActions/reverify_warm_model/warm_ram`
- `TestLiveHandleCanonicalResidencyQueryMatrixAllActions/warm_model/warm_ram`
- `TestLivePendingRuntimeIdentityDriftThroughHandle`
- `TestLivePendingWrongResourceQueryThroughHandle`
- `TestReconcilePendingPersistsCanonicalReplayForAllResidencyActions`
- `TestReconcilePendingPersistsCanonicalReplayForAllResidencyActions/demote_model`
- `TestReconcilePendingPersistsCanonicalReplayForAllResidencyActions/offload_model`
- `TestReconcilePendingPersistsCanonicalReplayForAllResidencyActions/protect_warm_model`
- `TestReconcilePendingPersistsCanonicalReplayForAllResidencyActions/reverify_warm_model`
- `TestReconcilePendingPersistsCanonicalReplayForAllResidencyActions/warm_model`
- `TestReconnectReconcileReducedBudgetPreservesRecency`
- `TestSignedReverifyValidationCloseFailureRetainsPendingAcrossRestart`
- `TestWarmCommandFailedLRUVictimCleanupRestoresReadiness`
- `TestWarmIdentityDriftCloseFailurePersistsPendingAcrossRestartAndCleanupRetry`
- `TestWarmRAMDeterministicPressureRollbackAndCleanup`
- `TestWarmRAMHeadroomDoesNotDoubleCountExistingPinnedBytes`
- `TestWarmRAMHotReloadInvalidatesWarmClaim`
- `TestWarmRAMIdentityDriftCloseFailureRetainsCleanupHandle`
- `TestWarmRAMInjectedBackendVerifiesIdentityAndCleanup`
- `TestWarmRAMKnownBrokenControl`
- `TestWarmRAMLRUCloseFailureInvokesSideEffectAndRetainsVictim`
- `TestWarmRAMReverifyIdentityDriftCloseFailureRetainsCleanupHandle`
- `TestWarmRAMTargetScopedIdentityAndReverification`
- `TestWarmRAMValidationCloseFailureRetainsCleanupHandle`

### vram-governor/internal/runtime/llamacpp

- `TestSnapshotNameAndPathAreBounded`

### vram-governor/internal/workloads

- `TestCheckpointDoesNotAdvertiseProbeOnlyAndPreservesOriginalOnSaveFault`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary/assign`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary/pause`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary/release`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary/restore_reload`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary/restore_restore`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary/restore_resume`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary/restore_reuse`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary/save`
- `TestCheckpointFaultMatrixEveryLifecycleBoundary/stop`
- `TestCheckpointRecoveryKeepsReadyFalseOnUnresolvedOperation`
- `TestCheckpointRecoveryRejectsMismatchedNodeEvidence`
- `TestNativeCommandProcessorAuthorizesExactCompensationCancel`
- `TestNativeHTTPCheckpointCASConflictAdoptsDurably`
- `TestProductionCheckpointOrderAndKVReuse`
- `TestResumeWithLeaseCancellationDuringReuseKeepsHandle`
- `TestResumeWithLeaseCancellationDuringReuseKeepsHandle/confirmed_cleanup`
- `TestResumeWithLeaseCancellationDuringReuseKeepsHandle/confirmed_cleanup_after_protocol_failure`
- `TestResumeWithLeaseCancellationDuringReuseKeepsHandle/unconfirmed_cleanup`
- `TestResumeWithLeaseCancellationDuringReuseKeepsHandle/unconfirmed_cleanup_after_protocol_failure`
- `TestSnapshotStoreCorruptExternalMetadataFailsClosedForScanOwnerAndReplacement`
- `TestSnapshotStoreDeleteRejectsActiveReferenceAndPreservesRestartRestore`
- `TestSnapshotStorePutOverwriteGuardsAndSameOwnerIdempotence`
- `TestSnapshotStoreQuotaAccountingFailsClosedAtMaxInt64`
- `TestSnapshotStoreQuotaAccountingUsesDeclaredExternalSizeAfterRestart`
- `TestSnapshotStoreRejectsTraversalSymlinkAndQuota`

