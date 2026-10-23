package workloads

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/trace"
)

func TestPlannerHistoryAndLearnedSpeedsMatchAfterPayloadStripping(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	finished := time.Now().UTC().Add(-40 * 24 * time.Hour)
	start := finished.Add(-time.Minute)
	performance := &domain.ExecutionPerformance{DurationMS: 60000, PromptTokens: 80, CompletionTokens: 40, PromptTPS: 8, DecodeTPS: 4, TotalTPS: 5}
	original := &domain.Workload{
		Request: domain.WorkloadRequest{ID: "history", OwnerID: "owner", Adapter: "llamacpp", WorkloadType: "llm.chat", Payload: json.RawMessage(`{"model":"m","messages":[{"role":"user","content":"hello"}],"stream":true,"max_tokens":100}`), Bounds: domain.WorkloadBounds{ContextTokens: 256}},
		Status:  domain.WorkloadSucceeded, CreatedAt: start, StartedAt: &start, FinishedAt: &finished, Plan: &domain.ExecutionPlan{Model: "m", TargetID: "gpu", AcceleratorID: "gpu0", CreatedAt: start},
		Execution: &domain.ExecutionHandle{Performance: performance},
	}
	if _, _, err := backing.CreateWorkload(ctx, original); err != nil {
		t.Fatal(err)
	}
	if _, err := backing.PruneWorkloadPayloads(ctx, time.Now().Add(-30*24*time.Hour), 30, 500); err != nil {
		t.Fatal(err)
	}
	stripped, err := backing.GetWorkload(ctx, original.Request.ID)
	if err != nil {
		t.Fatal(err)
	}
	originalRecord := trace.FromRow(store.TraceRow{Workload: original})
	strippedRecord := trace.FromRow(store.TraceRow{Workload: stripped})
	if !reflect.DeepEqual(originalRecord, strippedRecord) {
		t.Fatalf("planner trace changed after strip:\noriginal=%+v\nstripped=%+v", originalRecord, strippedRecord)
	}
	newManager := func() *Manager { return NewManager(quietLogger(), store.NewMemoryStore(), time.Second) }
	a, b := newManager(), newManager()
	defer a.Close()
	defer b.Close()
	target := Target{ID: "gpu", ModelPools: map[string]ModelPool{"m": {DecodeTPS: 10, PromptTPS: 20}}}
	a.observeSpeed(original, target)
	b.observeSpeed(stripped, target)
	decodeA, samplesA := a.speedsForTest("gpu", "m")
	decodeB, samplesB := b.speedsForTest("gpu", "m")
	if decodeA != decodeB || samplesA != samplesB || samplesA != 1 {
		t.Fatalf("learned speed differs: original=(%v,%d) stripped=(%v,%d)", decodeA, samplesA, decodeB, samplesB)
	}
}

func (m *Manager) speedsForTest(targetID, model string) (float64, int) {
	m.speeds.mu.Lock()
	defer m.speeds.mu.Unlock()
	entry := m.speeds.byKey[learnedSpeedKey(targetID, model)]
	if entry == nil {
		return 0, 0
	}
	return entry.decode, entry.samples
}
