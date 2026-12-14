package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func TestWorkloadPayloadRetentionIsTerminalHeldSafeAndBatchBounded(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Now().UTC()
	finished := now.Add(-40 * 24 * time.Hour)
	for i := 0; i < 501; i++ {
		id := "old-" + time.Unix(int64(i), 0).Format("150405")
		s.workloads[id] = &domain.Workload{
			Request: domain.WorkloadRequest{ID: id, Payload: json.RawMessage(`{"model":"m","messages":[{"content":"hello"}]}`), ArtifactRefs: []string{"input"}, Bounds: domain.WorkloadBounds{ContextTokens: 128}},
			Status:  domain.WorkloadSucceeded, Revision: 1, CreatedAt: finished, UpdatedAt: finished, FinishedAt: &finished,
			Plan:         &domain.ExecutionPlan{Model: "m", TargetID: "gpu", Material: json.RawMessage(`{"large":"secret"}`)},
			Execution:    &domain.ExecutionHandle{Opaque: json.RawMessage(`{"large":"secret"}`), Performance: &domain.ExecutionPerformance{PromptTokens: 50, CompletionTokens: 20, PromptTPS: 10, DecodeTPS: 5}},
			InlineOutput: json.RawMessage(`{"result":"private"}`), OutputRefs: []string{"output"}, Error: strings.Repeat("é", 800),
		}
	}
	active := &domain.Workload{Request: domain.WorkloadRequest{ID: "running"}, Status: domain.WorkloadRunning, FinishedAt: &finished}
	heldUntil := now.Add(time.Hour)
	held := &domain.Workload{Request: domain.WorkloadRequest{ID: "held"}, Status: domain.WorkloadSucceeded, FinishedAt: &finished, HeldUntil: &heldUntil}
	s.workloads[active.Request.ID] = active
	s.workloads[held.Request.ID] = held
	count, err := s.PruneWorkloadPayloads(ctx, now.Add(-30*24*time.Hour), 30, 501)
	if err != nil || count != WorkloadPayloadRetentionBatchLimit {
		t.Fatalf("stripped=%d err=%v, want batch cap %d", count, err, WorkloadPayloadRetentionBatchLimit)
	}
	remaining := 0
	for _, row := range s.workloads {
		if strings.HasPrefix(row.Request.ID, "old-") && row.PayloadRetention == nil {
			remaining++
		}
	}
	if remaining != 1 || active.PayloadRetention != nil || held.PayloadRetention != nil {
		t.Fatalf("remaining eligible=%d active=%+v held=%+v", remaining, active.PayloadRetention, held.PayloadRetention)
	}
	var stripped *domain.Workload
	for _, row := range s.workloads {
		if row.PayloadRetention != nil {
			stripped = row
			break
		}
	}
	if stripped.Request.Payload != nil || len(stripped.Request.ArtifactRefs) != 0 || stripped.InlineOutput != nil || len(stripped.OutputRefs) != 0 || stripped.Plan.Material != nil || stripped.Execution.Opaque != nil {
		t.Fatalf("bulky content remains: %+v", stripped)
	}
	if stripped.PayloadRetention.TraceCard.PromptBytes != 5 || stripped.PayloadRetention.TraceCard.Messages != 1 || stripped.PayloadRetention.TraceCard.Model != "m" {
		t.Fatalf("planner trace card not preserved: %+v", stripped.PayloadRetention.TraceCard)
	}
	if len(stripped.Error) > 1024 || stripped.Execution.Performance.PromptTokens != 50 || stripped.Plan.TargetID != "gpu" {
		t.Fatalf("compact history was changed: error bytes=%d workload=%+v", len(stripped.Error), stripped)
	}
}

func TestPlannerDecisionRetentionPreservesLatestAndPendingWithinBatch(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	now := time.Now().UTC()
	old := now.Add(-30 * 24 * time.Hour)
	for _, d := range []PlannerDecision{
		{ID: "old-a", At: old, Mode: "balanced", SnapshotDigest: "same"},
		{ID: "old-b", At: old.Add(time.Minute), Mode: "balanced", SnapshotDigest: "same"},
		{ID: "old-c", At: old.Add(2 * time.Minute), Mode: "balanced", SnapshotDigest: "same"},
		{ID: "old-pending", At: old, Mode: "balanced", SnapshotDigest: "pending"},
	} {
		if err := s.SavePlannerDecision(ctx, d); err != nil {
			t.Fatal(err)
		}
		if d.ID != "old-pending" {
			if err := s.ScorePlannerDecision(ctx, d.ID, d.At.Add(time.Second), 1, 0); err != nil {
				t.Fatal(err)
			}
		}
	}
	count, err := s.PrunePlannerDecisions(ctx, now.Add(-14*24*time.Hour), 1)
	if err != nil || count != 1 {
		t.Fatalf("deleted=%d err=%v, want one-row batch", count, err)
	}
	rows, err := s.ListPlannerDecisions(ctx, time.Time{}, -1)
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, row := range rows {
		ids[row.ID] = true
	}
	if len(rows) != 3 || !ids["old-c"] || !ids["old-pending"] {
		t.Fatalf("planner-required rows lost or batch exceeded: %+v", rows)
	}
}
