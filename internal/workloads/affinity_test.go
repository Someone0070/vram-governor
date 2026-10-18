package workloads

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func affinityRow(id, model string, priority int, at time.Time) *domain.Workload {
	payload, _ := json.Marshal(map[string]string{"model": model})
	return &domain.Workload{Request: domain.WorkloadRequest{ID: id, Priority: priority, Payload: payload}, Status: domain.WorkloadWaiting, CreatedAt: at}
}

func affinityOrder(rows []*domain.Workload) string {
	ids := make([]string, len(rows))
	for i, row := range rows {
		ids[i] = row.Request.ID
	}
	return strings.Join(ids, ",")
}

func TestModelAffinityGroupsSameModelRequests(t *testing.T) {
	base := time.Now()
	rows := []*domain.Workload{
		affinityRow("a1", "a", 50, base), affinityRow("b1", "b", 50, base.Add(time.Second)),
		affinityRow("a2", "a", 50, base.Add(2*time.Second)), affinityRow("c1", "c", 50, base.Add(3*time.Second)),
		affinityRow("a3", "a", 50, base.Add(4*time.Second)),
	}
	if got := affinityOrder(groupByModelAffinity(rows, nil, time.Minute)); got != "a1,a2,a3,b1,c1" {
		t.Fatalf("got %s", got)
	}
}

func TestModelAffinityLoadedModelGoesFirst(t *testing.T) {
	base := time.Now()
	rows := []*domain.Workload{
		affinityRow("b1", "b", 50, base), affinityRow("a1", "a", 50, base.Add(time.Second)),
		affinityRow("b2", "b", 50, base.Add(2*time.Second)), affinityRow("a2", "a", 50, base.Add(3*time.Second)),
	}
	if got := affinityOrder(groupByModelAffinity(rows, map[string]bool{"a": true}, time.Minute)); got != "a1,a2,b1,b2" {
		t.Fatalf("got %s", got)
	}
}

func TestModelAffinityKeepsPriorityWindowAndUnmodelledRows(t *testing.T) {
	base := time.Now()
	comfy := &domain.Workload{Request: domain.WorkloadRequest{ID: "img", Priority: 50, Payload: json.RawMessage(`{"prompt":{}}`)}, Status: domain.WorkloadWaiting, CreatedAt: base.Add(time.Second)}
	running := affinityRow("run", "a", 50, base.Add(1500*time.Millisecond))
	running.Status = domain.WorkloadRunning
	rows := []*domain.Workload{
		affinityRow("hi", "b", 90, base), // higher priority stays first
		affinityRow("a1", "a", 50, base), comfy, running, affinityRow("b1", "b", 50, base.Add(2*time.Second)),
		affinityRow("a2", "a", 50, base.Add(3*time.Second)),
		affinityRow("a-late", "a", 50, base.Add(5*time.Minute)), // outside the window: no jump
		affinityRow("lo", "a", 10, base.Add(4*time.Second)),     // lower priority never jumps
	}
	got := affinityOrder(groupByModelAffinity(rows, nil, time.Minute))
	if got != "hi,a1,a2,img,run,b1,a-late,lo" {
		t.Fatalf("got %s", got)
	}
}
