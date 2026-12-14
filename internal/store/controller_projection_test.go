package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
)

func TestControllerProjectionsBoundedWithProductionHistory(t *testing.T) {
	ctx := context.Background()
	m := NewMemoryStore()
	now := time.Now().UTC()
	finished := now.Add(-time.Minute)
	payload, _ := json.Marshal(map[string]string{"model": "qwen3.8-27b-q5_k_m", "prompt": strings.Repeat("x", 1<<20)})
	// Shared immutable fixture material avoids manufacturing gigabytes of copies.
	for i := 0; i < 5015; i++ {
		id := fmt.Sprint(i)
		status := domain.WorkloadRunning
		var end *time.Time
		if i >= 15 {
			status = domain.WorkloadSucceeded
			end = &finished
		}
		m.workloads[id] = &domain.Workload{Revision: 1, Request: domain.WorkloadRequest{ID: id, Adapter: "llamacpp", Payload: payload}, Status: status, CreatedAt: finished, UpdatedAt: now, FinishedAt: end}
	}
	// Approval requests are not planner/watchdog work and must not repeatedly
	// hydrate large bodies just to be filtered from every cadence snapshot.
	m.workloads["approval"] = &domain.Workload{Revision: 1, Request: domain.WorkloadRequest{ID: "approval", Payload: payload}, Status: domain.WorkloadPendingApproval}
	for i := 0; i < 50000; i++ {
		id := fmt.Sprint(i)
		m.nodeCommands[id] = &domain.NodeCommand{ID: id, NodeID: "node", Command: "query_model_state", Status: domain.NodeCommandSucceeded, CreatedAt: finished, CompletedAt: &finished}
	}
	m.nodeCommands["uncertain"] = &domain.NodeCommand{ID: "uncertain", NodeID: "node", Status: domain.NodeCommandSent, Uncertain: true}
	m.nodeCommands["child"] = &domain.NodeCommand{ID: "child", NodeID: "node", ReconcilesCommandID: "uncertain", Status: domain.NodeCommandSucceeded, CompletedAt: &finished}
	revisions, err := m.ListWorkloadRevisions(ctx, nil)
	if err != nil || len(revisions) != 15 {
		t.Fatalf("active revisions=%d err=%v", len(revisions), err)
	}
	outcomes, err := m.ListWorkloadOutcomes(ctx, []string{"0", "5000"})
	if err != nil || len(outcomes) != 2 {
		t.Fatalf("outcomes=%d err=%v", len(outcomes), err)
	}
	body, _ := json.Marshal(outcomes)
	if len(body) > 1024 || strings.Contains(string(body), "prompt") {
		t.Fatalf("outcome decoded request material: %d", len(body))
	}
	samples, err := m.ListProgressWorkloadSamples(ctx, finished, DurationEvidenceSamples)
	if err != nil || len(samples) != DurationEvidenceSamples {
		t.Fatalf("progress samples=%d err=%v", len(samples), err)
	}
	body, _ = json.Marshal(samples)
	if len(body) > DurationEvidenceSamples*4096 {
		t.Fatalf("progress decode bytes=%d", len(body))
	}
	rows, err := m.ListNodeCommandRecovery(ctx, "node", "")
	if err != nil || len(rows) != 2 {
		t.Fatalf("recovery rows=%d err=%v", len(rows), err)
	}
	body, _ = json.Marshal(rows)
	if len(body) > 4096 {
		t.Fatalf("recovery decode bytes=%d", len(body))
	}
	t.Logf("15 active/5000 finished/50000 commands: outcome_bytes=%d progress_rows=%d recovery_rows=%d", lenMustJSON(t, outcomes), len(samples), len(rows))
}
func lenMustJSON(t *testing.T, v any) int {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return len(b)
}
