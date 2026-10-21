# Phase 5b implementation and validation

Status: partial; native ComfyUI live stop/start is not enabled.

Implemented

- Runtime placements and compatible installed targets, per-card capability memory (advertised standalone fallback), measured load/stop observations, queued/running speech and ComfyUI wall-time work from finished history. Unknown service times remain explicit.
- Makespan scheduling, memory fit, running-work protection, objective-driven speech migration, and explanations of memory freed and LLM queue gain.
- Explicit speech:* / comfy:* or target opt-in; durable pause state, restart recovery, installed-endpoint resume, and new-demand wakeup.
- Existing speech /unload, managed ComfyUI observed /v1/reclaim, reservations, GPU active profiles, and lazy model-loading admission are reused. No new process manager is introduced.

Remaining requirement

Native LB-hosted ComfyUI (including a native cmp170-comfy-ui target) cannot be stopped live through its existing /free path: this repository deliberately rejects it without correlated authoritative reclaim status. Such placements carry control_unavailable and remain shadow for stop actions even when the runtime class is opted in. Managed ComfyUI targets execute through the existing observed-reclaim contract. Starting means resuming admission at an installed endpoint; launching or relocating service processes is not implemented.

Validation

Go 1.23.4 windows/amd64, repository root E:/Anti Gravity/lbp-wt-p5b; commands executed directly as child processes because the shell tool could not initialize. GOCACHE/GOTMPDIR use an isolated OS temporary directory; TEMP/TMP use internal/planner/.p5b-testtmp so canonical-state tests can access their files.

- gofmt: clean.
- go vet ./internal/... ./cmd/...: passed (exit 0).
- Runtime and planner focused tests: passed.
- go test ./internal/... ./cmd/... -count=1: exit 1, exactly the same eight failures listed below. Planner, workloads, store, nodeagent, wsproto and the remaining packages passed.
- Allowed-path and existing non-ASCII preservation checks: passed.

Unmodified HEAD comparison

An archive of HEAD 0f3eeb18ee2ddecf8020846a613a2528f9c69dd6 was extracted without edits and tested with the same Go toolchain and TEMP/TMP settings. The full command exited 1 and reproduced these eight failures:

- TestPhase4aCoreRestartQueuedAndStreaming
- TestPhase4aToolCallInterruptionIsCounted
- TestPhase4aEdgePoolPausedStreamRestart
- TestCoreDownFiveSecondsHoldsNewRequest
- TestDrainingCoreReplaysIdenticalBody
- TestGenericWebsocketPassesThrough
- TestCoreSocketPermissionsAndActiveListener
- TestCoreGracefulStopFinishesInflightStream

The first seven report Unix socket bind: invalid argument for the long Windows temporary paths. TestCoreGracefulStopFinishesInflightStream reports private listener did not start. These are evidenced on unmodified HEAD, rather than inferred from their location.

No commit was created.
