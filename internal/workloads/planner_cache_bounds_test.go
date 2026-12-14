package workloads

import (
	"context"
	"testing"
	"time"
	"vram-governor/internal/store"
)

func TestPlannerEvidenceEvictsUnderlyingAge(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	m.RegisterTarget(Target{ID: "one", Models: []string{"m"}})
	capacity := m.plannerEvidenceCapacity()
	now := time.Now()
	for i := 0; i <= capacity; i++ {
		at := now.Add(time.Duration(i) * time.Second)
		id := at.String()
		m.rememberPlannerScore(store.PlannerDecision{ID: id, At: at, JobIDs: []string{"job"}})
		m.planner.mu.Lock()
		m.rememberPlannerRatioLocked(id, at, float64(i+1), capacity)
		m.planner.mu.Unlock()
	}
	// A late result with old underlying evidence must evict itself.
	m.rememberPlannerScore(store.PlannerDecision{ID: "late-old", At: now.Add(-time.Second), JobIDs: []string{"job"}})
	m.planner.mu.Lock()
	m.rememberPlannerRatioLocked("late-old", now.Add(-time.Second), 1, capacity)
	m.planner.mu.Unlock()
	if len(m.planner.pendingScores) != capacity || len(m.planner.scatterEvidence) != capacity {
		t.Fatal("unbounded cache")
	}
	if _, ok := m.planner.pendingScores["late-old"]; ok {
		t.Fatal("late old score pinned evidence")
	}
	if _, ok := m.planner.scatterEvidence["late-old"]; ok {
		t.Fatal("late old ratio pinned evidence")
	}
	// Empty queue does not affect the evidence bound or manufacture jobs.
	s, err := m.PlannerSnapshot(context.Background())
	if err != nil || len(s.Jobs) != 0 {
		t.Fatal(s, err)
	}
}
