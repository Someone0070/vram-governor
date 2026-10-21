package planner

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func TestChurningPassUsesLiveHeapAndPublishes(t *testing.T) {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	b := BeginMeasuredPass(context.Background(), Resources{MemoryBytes: 8 << 20, CPUShare: float64(runtime.GOMAXPROCS(0))})
	for i := 0; i < 64; i++ {
		garbage := make([]byte, 1<<20)
		runtime.KeepAlive(garbage)
		runtime.GC()
		if b.Check() {
			t.Fatalf("churn stopped pass: %s", b.Reason())
		}
	}
	s := scenario27(7, 1000)
	keep := Keep(s)
	p := SearchWithin(s, b, keep)
	runtime.ReadMemStats(&after)
	if after.TotalAlloc-before.TotalAlloc <= b.AllocationCeiling() {
		t.Fatal("fixture did not exceed cumulative allowance")
	}
	if len(p.Unplaced) != 0 || len(p.Assignments) != len(s.Jobs) || !ShouldChange(keep, p) {
		t.Fatalf("no complete improved plan: %+v", p)
	}
	if p.BudgetStop == "memory budget" {
		t.Fatal("garbage charged as live memory")
	}
}

// Stop exactly at the first completed evaluation, without interrupting its
// event loop. This exercises the previously discarded final complete result.
type stopAfterEvaluation struct {
	context.Context
	budget *PassBudget
	reason string
}

func (c *stopAfterEvaluation) Err() error {
	b := c.budget
	if b.unitAlloc > 0 && b.unitStarted.IsZero() {
		switch c.reason {
		case "memory budget":
			b.allocationLimit = 0
		case "wall/CPU budget":
			b.deadline = time.Now().Add(-time.Nanosecond)
		case "cancelled":
			return context.Canceled
		}
	}
	return nil
}
func TestBudgetStopPublishesLastCompleteImprovement(t *testing.T) {
	for _, reason := range []string{"memory budget", "wall/CPU budget", "cancelled"} {
		t.Run(reason, func(t *testing.T) {
			s := scenario27(7, 1000)
			keep := Keep(s)
			b := BeginMeasuredPass(context.Background(), Resources{MemoryBytes: 64 << 20, CPUShare: float64(runtime.GOMAXPROCS(0))})
			b.ctx = &stopAfterEvaluation{context.Background(), b, reason}
			p := SearchWithin(s, b, keep)
			if p.BudgetStop != reason || p.Evaluations != 1 || !ShouldChange(keep, p) || len(p.Assignments) != len(s.Jobs) || len(p.Unplaced) != 0 || !safeMoves(s, p) {
				t.Fatalf("lost completed improvement: %+v", p)
			}
		})
	}
}

func TestLiveBudgetReservesEvaluationAndHonorsSoftCeiling(t *testing.T) {
	var stat runtime.MemStats
	runtime.ReadMemStats(&stat)
	b := BeginMeasuredPass(context.Background(), Resources{MemoryBytes: 64 << 20, CPUShare: 1})
	// A known next evaluation must fit even if an earlier GC lowered the live
	// heap below the pass baseline (unsigned subtraction must not wrap).
	b.allocationStart = stat.HeapAlloc + 1
	b.maxUnitBytes = b.AllocationCeiling() + 1
	if b.StartUnit() || b.Reason() != "memory budget" {
		t.Fatal("evaluation admitted beyond live allowance")
	}
}

func TestLiveBudgetHonorsManagedProcessCeiling(t *testing.T) {
	processMemory.Lock()
	oldEnvelope, oldKnown, oldEvaluation := processMemory.envelope, processMemory.known, processMemory.evaluation
	var stat runtime.MemStats
	runtime.ReadMemStats(&stat)
	managed := subtract(stat.Sys, stat.HeapReleased)
	// An evaluation larger than remaining mapped-process headroom is refused
	// even though the live heap allowance has plenty of space.
	processMemory.envelope = MemoryEnvelope{SoftLimit: managed, Remainder: 64 << 20}
	processMemory.known = true
	processMemory.evaluation = 1
	processMemory.Unlock()
	defer func() {
		processMemory.Lock()
		defer processMemory.Unlock()
		processMemory.envelope, processMemory.known, processMemory.evaluation = oldEnvelope, oldKnown, oldEvaluation
	}()
	b := BeginMeasuredPass(context.Background(), Resources{MemoryBytes: 64 << 20, CPUShare: 1})
	if b.StartUnit() || b.Reason() != "memory budget" {
		t.Fatal("admitted evaluation at process soft limit")
	}
}
