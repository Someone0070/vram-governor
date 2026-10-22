package store

import (
	"context"
	"fmt"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func historyFixture(t *testing.T) (*MemoryStore, time.Time) {
	t.Helper()
	m := NewMemoryStore()
	now := time.Now().UTC()
	for i := 0; i < 5000; i++ {
		at := now.Add(-3 * FleetHistoryWindow).Add(time.Duration(i) * time.Second)
		start := at.Add(-time.Second)
		c := &domain.NodeCommand{ID: fmt.Sprintf("c-%04d", i), NodeID: "node", IdempotencyKey: fmt.Sprintf("key-%04d", i), Command: "load_model", Status: domain.NodeCommandSucceeded, CreatedAt: at, SentAt: &start, CompletedAt: &at, ExpiresAt: at, UpdatedAt: at}
		if _, _, err := m.CreateNodeCommand(context.Background(), c); err != nil {
			t.Fatal(err)
		}
		tr := &domain.ResidencyTransition{ID: fmt.Sprintf("t-%04d", i), IdempotencyKey: fmt.Sprintf("transition-key-%04d", i), TargetID: "target", Model: "model", FromTier: domain.ResidencyColdDisk, ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionSucceeded, CreatedAt: at, StartedAt: &start, FinishedAt: &at, FencingToken: int64(i + 1), TargetGeneration: 1, ExecutionFingerprint: "stable"}
		if _, _, err := m.CreateResidencyTransition(context.Background(), tr); err != nil {
			t.Fatal(err)
		}
	}
	return m, now
}

func TestControllerHistoryReadersBoundedOnLargeFixture(t *testing.T) {
	m, _ := historyFixture(t)
	ctx := context.Background()
	// Add old unsettled roots and a completed reconciling child. Thousands of
	// unrelated settled bodies must not be returned by recovery.
	m.nodeCommands["c-0000"].Status = domain.NodeCommandSent
	m.nodeCommands["c-0001"].Uncertain = true
	m.nodeCommands["c-0002"].Status = domain.NodeCommandFailed
	m.nodeCommands["c-0002"].Error = "unresolved: awaiting runtime evidence"
	m.nodeCommands["c-0003"].ReconcilesCommandID = "c-0000"
	rows, err := m.ListNodeCommandRecovery(ctx, "node", "")
	if err != nil || len(rows) != 4 {
		t.Fatalf("recovery read %d bodies: %v", len(rows), err)
	}
	samples, err := m.ListNodeCommandDurationSamples(ctx, "node", "load_model")
	if err != nil || len(samples) != DurationEvidenceSamples {
		t.Fatalf("duration read %d bodies: %v", len(samples), err)
	}
	if samples[0].ID != "c-4999" || samples[len(samples)-1].ID != "c-4980" {
		t.Fatalf("wrong recent duration window: %s..%s", samples[0].ID, samples[len(samples)-1].ID)
	}
	m.transitions["t-0000"].Status = domain.ResidencyTransitionRunning
	m.transitions["t-0001"].ProjectionRepairPending = true
	recovery, err := m.ListRecoverableResidencyTransitions(ctx, "target")
	if err != nil || len(recovery) != 2 {
		t.Fatalf("transition recovery read %d bodies: %v", len(recovery), err)
	}
	transitions, err := m.ListTargetResidencyTransitions(ctx, "target", "model")
	if err != nil || len(transitions) != DurationEvidenceSamples+2 {
		t.Fatalf("target read %d bodies: %v", len(transitions), err)
	}
	admin, _ := m.ListResidencyTransitions(ctx, 100)
	if len(admin) != 100 {
		t.Fatalf("admin read %d bodies", len(admin))
	}
	commands, _ := m.ListNodeCommands(ctx, "node", 100)
	if len(commands) != 100 {
		t.Fatalf("command admin read %d bodies", len(commands))
	}
	for i := 0; i < 5000; i++ {
		id := fmt.Sprintf("profile-%04d", i)
		at := time.Unix(int64(i), 0)
		m.nodeCommands[id] = &domain.NodeCommand{ID: id, NodeID: "profile-node", Command: "switch_runtime_profile", Args: map[string]any{"target_id": "route"}, Status: domain.NodeCommandSucceeded, CreatedAt: at}
	}
	profiles, err := m.ListRuntimeProfileCommandHistory(ctx, "profile-node")
	if err != nil || len(profiles) != 1 || profiles[0].ID != "profile-4999" {
		t.Fatalf("profile window: %d %v", len(profiles), err)
	}
}

func TestControllerRetentionWindowsReferencesBatchesAndRerun(t *testing.T) {
	m, now := historyFixture(t)
	ctx := context.Background()
	m.nodeCommands["c-0000"].Status = domain.NodeCommandSent
	m.nodeCommands["c-0001"].Uncertain = true
	m.nodeCommands["c-0002"].Status = domain.NodeCommandFailed
	m.nodeCommands["c-0002"].Error = "unresolved: runtime"
	m.nodeCommands["c-0003"].ReconcilesCommandID = "c-0000"
	// Follow one level from the unsettled command; the settled child must not
	// recursively protect its own transition reference.
	m.nodeCommands["c-0000"].Args = map[string]any{"original_command_id": "c-0004"}
	m.nodeCommands["c-0004"].Args = map[string]any{"transition_id": "t-0004"}
	m.nodeCommands["c-0005"].ExpiresAt = now.Add(time.Minute)
	m.transitions["t-0000"].Status = domain.ResidencyTransitionRunning
	m.transitions["t-0001"].Status = domain.ResidencyTransitionManualReconciliation
	m.transitions["t-0002"].ProjectionRepairPending = true
	m.transitions["t-0003"].Status = domain.ResidencyTransitionFailed
	m.transitions["t-0003"].Error = "unresolved: side effect"
	// High-water marks and latest completion can be older than created-order
	// samples and admin history.
	m.transitions["t-0010"].FencingToken = 10000
	m.transitions["t-0011"].TargetGeneration = 10000
	future := now.Add(time.Second)
	m.transitions["t-0012"].FinishedAt = &future
	m.transitions["t-0013"].ExecutionFingerprint = "previous-runtime"
	m.transitions["t-0014"].LeaseOriginAcceleratorID = "card"
	m.transitions["t-0014"].LeaseOriginWorkloadID = "lease-owner"
	m.transitions["t-0014"].LeaseOriginFencingToken = 42
	m.leases["card"] = &domain.AcceleratorLease{AcceleratorID: "card", WorkloadID: "lease-owner", FencingToken: 42, ExpiresAt: now.Add(time.Minute)}
	m.nodeCommands["c-0006"].Status = domain.NodeCommandStatus("manual_reconciliation_required")
	m.workloads["active"] = &domain.Workload{Status: domain.WorkloadRunning, Plan: &domain.ExecutionPlan{ResidencyTransitionIDs: []string{"t-0005"}}}
	// A fleet load within the largest reader window survives even if created old.
	fleetEnd := now.Add(-FleetHistoryWindow + time.Minute)
	m.transitions["t-0006"].FinishedAt = &fleetEnd
	needC, _ := m.ListNodeCommandDurationSamples(ctx, "node", "load_model")
	needT, _ := m.ListTargetResidencyTransitions(ctx, "target", "model")
	adminC, _ := m.ListNodeCommands(ctx, "node", ControllerHistoryLimit)
	adminT, _ := m.ListResidencyTransitions(ctx, ControllerHistoryLimit)
	totalC, totalT := int64(0), int64(0)
	for pass := 0; pass < 200; pass++ {
		result, err := m.PruneControllerHistory(ctx, now, 37)
		if err != nil {
			t.Fatal(err)
		}
		if result.NodeCommands > 37 || result.ResidencyTransitions > 37 {
			t.Fatalf("unbounded deletion: %+v", result)
		}
		totalC += result.NodeCommands
		totalT += result.ResidencyTransitions
		if result == (ControllerRetentionResult{}) {
			break
		}
		if pass == 199 {
			t.Fatal("retention did not converge")
		}
	}
	if totalC < 3000 || totalT < 3000 {
		t.Fatalf("history not reclaimed: commands=%d transitions=%d", totalC, totalT)
	}
	for _, rows := range [][]*domain.NodeCommand{needC, adminC} {
		for _, c := range rows {
			if _, err := m.GetNodeCommand(ctx, c.ID); err != nil {
				t.Fatalf("deleted command reader evidence %s", c.ID)
			}
		}
	}
	for _, rows := range [][]*domain.ResidencyTransition{needT, adminT} {
		for _, tr := range rows {
			if _, err := m.GetResidencyTransition(ctx, tr.ID); err != nil {
				t.Fatalf("deleted transition reader evidence %s", tr.ID)
			}
		}
	}
	for _, id := range []string{"c-0000", "c-0001", "c-0002", "c-0003", "c-0004", "c-0005", "c-0006"} {
		if _, err := m.GetNodeCommand(ctx, id); err != nil {
			t.Fatalf("deleted protected command %s", id)
		}
	}
	for _, id := range []string{"t-0000", "t-0001", "t-0002", "t-0003", "t-0005", "t-0006", "t-0010", "t-0011", "t-0012", "t-0013", "t-0014"} {
		if _, err := m.GetResidencyTransition(ctx, id); err != nil {
			t.Fatalf("deleted protected transition %s", id)
		}
	}
	if _, err := m.GetResidencyTransition(ctx, "t-0004"); err != ErrNotFound {
		t.Fatalf("followed a second-level reference: %v", err)
	}
	again, err := m.PruneControllerHistory(ctx, now, 37)
	if err != nil || again != (ControllerRetentionResult{}) {
		t.Fatalf("non-idempotent rerun: %+v %v", again, err)
	}
	// Deleting the key index too permits a fresh create instead of dereferencing
	// a removed row. The reporting index cannot return removed transition bodies.
	c := &domain.NodeCommand{ID: "replacement", NodeID: "node", IdempotencyKey: "key-0100", Status: domain.NodeCommandQueued}
	if _, created, err := m.CreateNodeCommand(ctx, c); err != nil || !created {
		t.Fatalf("stale idempotency index: %v %v", created, err)
	}
	loads, err := m.ListFleetLoads(ctx, time.Time{}, future.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for _, tr := range loads {
		if tr == nil {
			t.Fatal("deleted transition left in reporting index")
		}
	}
}

func TestControllerHistoryReferencesIgnorePayloadStrings(t *testing.T) {
	refs := map[string]bool{}
	historyStrings(&domain.Workload{Plan: &domain.ExecutionPlan{ResidencyTransitionIDs: []string{"transition"}}, StreamOutput: make([]byte, 4<<20), Error: "not-a-reference"}, refs)
	historyStrings(&domain.NodeCommand{ReconcilesCommandID: "parent", Args: map[string]any{"original_command_id": "original", "original_idempotency_key": "original-key", "transition_id": "linked-transition", "image": "payload-id", "prompt": "prompt-id"}}, refs)
	for _, id := range []string{"transition", "parent", "original", "original-key", "linked-transition"} {
		if !refs[id] {
			t.Fatalf("missing named reference %s", id)
		}
	}
	if len(refs) != 5 {
		t.Fatalf("payload strings were discovered as references: %v", refs)
	}
}

// Preparation is deliberately measured separately: it discovers metadata keys
// and materializes protection once. Each subsequent batch examines only its
// candidate IDs, independent of the remaining journal size.
func TestControllerHistoryRetentionBatchWorkBounded(t *testing.T) {
	m := NewMemoryStore()
	now := time.Now().UTC()
	base := now.Add(-4 * FleetHistoryWindow)
	for i := 0; i < 50000; i++ {
		at := base.Add(time.Duration(i) * time.Second)
		start := at.Add(-time.Second)
		id := fmt.Sprintf("c-%05d", i)
		c := &domain.NodeCommand{ID: id, NodeID: fmt.Sprintf("node-%d", i%10), Command: "load_model", IdempotencyKey: id, Status: domain.NodeCommandSucceeded, CreatedAt: at, ExpiresAt: at, SentAt: &start, CompletedAt: &at}
		m.nodeCommands[id] = c
		m.nodeCommandKeys[c.NodeID+"\x00"+id] = id
	}
	for i := 0; i < 22000; i++ {
		at := base.Add(time.Duration(i) * time.Second)
		start := at.Add(-time.Second)
		id := fmt.Sprintf("t-%05d", i)
		tr := &domain.ResidencyTransition{ID: id, IdempotencyKey: id, TargetID: fmt.Sprintf("target-%d", i%8), Model: "model", FromTier: domain.ResidencyColdDisk, ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionSucceeded, CreatedAt: at, StartedAt: &start, FinishedAt: &at, FencingToken: int64(i + 1), TargetGeneration: 1, ExecutionFingerprint: "stable"}
		m.transitions[id] = tr
		m.transitionKeys[id] = id
	}
	// A long settled chain used to require repeated closure scans. Only the
	// first link from this unsettled root may survive, including by key.
	m.nodeCommands["c-00000"].Status = domain.NodeCommandSent
	for i := 0; i < 500; i++ {
		m.nodeCommands[fmt.Sprintf("c-%05d", i)].Args = map[string]any{"original_command_id": fmt.Sprintf("c-%05d", i+1)}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	start := time.Now()
	pass := m.prepareControllerHistoryLocked(now)
	t.Logf("prepare 50000 commands + 22000 transitions: %s; metadata rows=%d", time.Since(start), pass.preparedRows)
	if pass.preparedRows != 72000 {
		t.Fatalf("preparation rows=%d", pass.preparedRows)
	}
	batches := 0
	var deleted ControllerRetentionResult
	for len(pass.commands)+len(pass.transitions) > 0 {
		beforeC, beforeT := pass.examinedCommands, pass.examinedTransitions
		start = time.Now()
		result := m.pruneControllerHistoryBatchLocked(now, controllerPruneBatchSize, pass)
		if batches == 0 {
			t.Logf("first batch: %s; deleted=%+v", time.Since(start), result)
		}
		examinedC, examinedT := pass.examinedCommands-beforeC, pass.examinedTransitions-beforeT
		if examinedC > controllerPruneBatchSize || examinedT > controllerPruneBatchSize {
			t.Fatalf("batch examined %d commands, %d transitions", examinedC, examinedT)
		}
		if int64(examinedC) != result.NodeCommands || int64(examinedT) != result.ResidencyTransitions {
			t.Fatal("settled fixture required extra examinations")
		}
		deleted.NodeCommands += result.NodeCommands
		deleted.ResidencyTransitions += result.ResidencyTransitions
		batches++
	}
	if deleted.NodeCommands < 39000 || deleted.ResidencyTransitions < 20000 || batches < 100 {
		t.Fatalf("insufficient reclamation: batches=%d deleted=%+v", batches, deleted)
	}
	if m.nodeCommands["c-00001"] == nil || m.nodeCommands["c-00002"] != nil {
		t.Fatal("reference traversal was not exactly one level")
	}
	t.Logf("%d batches, examined commands=%d transitions=%d", batches, pass.examinedCommands, pass.examinedTransitions)
}

func TestControllerHistoryOnlyLiveOwnersContributeReferences(t *testing.T) {
	m, now := historyFixture(t)
	m.plannerActions = map[string]PlannerAction{}
	m.llmCheckpointOps["settled"] = &LLMCheckpointOperation{ID: "c-0007", Phase: "completed", CleanupState: "confirmed", RecoveryState: "adopted"}
	m.llmCheckpointOps["cleanup"] = &LLMCheckpointOperation{ID: "operation", IdempotencyKey: "key-0008", Phase: "completed", CleanupState: "failed"}
	m.llmCheckpointOps["released"] = &LLMCheckpointOperation{ID: "c-0009", Phase: "released"}
	m.llmCheckpointOps["failed"] = &LLMCheckpointOperation{ID: "c-0010", Phase: "failed"}
	m.llmDisplacementOps["live"] = &LLMDisplacementOperation{ID: "displacement", Phase: "uncertain", CommandIntents: []LLMDisplacementCommandIntent{{CommandID: "c-0011"}}}
	m.llmDisplacementOps["settled"] = &LLMDisplacementOperation{ID: "displacement-done", Phase: "completed", CommandIntents: []LLMDisplacementCommandIntent{{CommandID: "c-0012"}}}
	m.plannerActions["live"] = PlannerAction{ID: "c-0013"}
	m.plannerActions["settled"] = PlannerAction{ID: "c-0014", FinishedAt: &now}
	m.workloads["live"] = &domain.Workload{Status: domain.WorkloadRunning, Plan: &domain.ExecutionPlan{ResidencyTransitionIDs: []string{"t-0007"}}}
	m.workloads["settled"] = &domain.Workload{Status: domain.WorkloadSucceeded, Plan: &domain.ExecutionPlan{ResidencyTransitionIDs: []string{"t-0008"}}}
	if _, err := m.PruneControllerHistory(context.Background(), now, 250); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"c-0008", "c-0009", "c-0011", "c-0013"} {
		if m.nodeCommands[id] == nil {
			t.Fatalf("lost live owner's direct reference %s", id)
		}
	}
	for _, id := range []string{"c-0007", "c-0010", "c-0012", "c-0014"} {
		if m.nodeCommands[id] != nil {
			t.Fatalf("settled owner protected %s", id)
		}
	}
	if m.transitions["t-0007"] == nil || m.transitions["t-0008"] != nil {
		t.Fatal("workload references ignored activity state")
	}
}

func TestControllerHistoryProfileTimestampTie(t *testing.T) {
	at := time.Now()
	rows := []*domain.NodeCommand{
		{ID: "a", NodeID: "node", Command: "switch_runtime_profile", Status: domain.NodeCommandSucceeded, CreatedAt: at},
		{ID: "b", NodeID: "node", Command: "switch_runtime_profile", Status: domain.NodeCommandSucceeded, CreatedAt: at},
	}
	keep := profileWindow(rows)
	if len(keep) != 2 || !keep["a"] || !keep["b"] {
		t.Fatalf("latest profile ambiguity was lost: %v", keep)
	}
}
