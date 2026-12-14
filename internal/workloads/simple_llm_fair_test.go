package workloads

import (
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func fairJob(id, owner string, priority int, created time.Time) *domain.Workload {
	return &domain.Workload{Request: domain.WorkloadRequest{ID: id, OwnerID: owner, Priority: priority}, CreatedAt: created}
}

func TestFairOrderPutsOneOffRequestAheadOfBulkBacklog(t *testing.T) {
	base := time.Date(2026, 11, 14, 22, 0, 0, 0, time.UTC)
	queue := []*domain.Workload{}
	for i := 0; i < 5; i++ {
		queue = append(queue, fairJob("bulk-"+string(rune('a'+i)), "home", 60, base.Add(time.Duration(i)*time.Second)))
	}
	queue = append(queue, fairJob("small", "calliope-farm", 20, base.Add(time.Hour)))
	// home already has 4 running; the lone low-priority request must still go first.
	ordered := fairSimpleLLMOrder(queue, map[string]int{"home": 4})
	if ordered[0].Request.ID != "small" {
		t.Fatalf("one-off request should be first, got %s", ordered[0].Request.ID)
	}
	for i, id := range []string{"bulk-a", "bulk-b", "bulk-c", "bulk-d", "bulk-e"} {
		if ordered[i+1].Request.ID != id {
			t.Fatalf("bulk order changed at %d: got %s want %s", i+1, ordered[i+1].Request.ID, id)
		}
	}
}

func TestFairOrderInterleavesClientsWithEqualLoad(t *testing.T) {
	base := time.Date(2026, 11, 14, 22, 0, 0, 0, time.UTC)
	queue := []*domain.Workload{
		fairJob("a1", "a", 50, base), fairJob("a2", "a", 50, base.Add(1)), fairJob("a3", "a", 50, base.Add(2)),
		fairJob("b1", "b", 50, base.Add(10)), fairJob("b2", "b", 50, base.Add(11)),
	}
	got := ""
	for _, w := range fairSimpleLLMOrder(queue, nil) {
		got += w.Request.ID + " "
	}
	if got != "a1 b1 a2 b2 a3 " {
		t.Fatalf("expected round robin, got %q", got)
	}
}
