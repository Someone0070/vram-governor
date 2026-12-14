package workloads

import (
	"testing"
	"time"

	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

// A planner pass holds planner.mu for long stretches; admission must keep
// the configured throughput objective instead of falling back to latency.
func TestThroughputObjectiveSurvivesBusyPlanner(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	m.planner.mu.Lock()
	m.setPlannerRuntimeLocked(store.PlannerRuntime{Objective: planner.Throughput})
	busy := m.throughputObjective()
	m.planner.mu.Unlock()
	if !busy {
		t.Fatal("throughput objective read as latency while the planner held its lock")
	}
	if !m.throughputObjective() {
		t.Fatal("throughput objective lost after the planner released its lock")
	}
}
