package workloads

import (
	"context"
	"runtime"
	"time"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

// Historical plans can dwarf their scalar scores. Calibrate one bounded row,
// then admit only as many decoded rows as measured memory and pass time allow.
// Postgres applies this limit before reading JSON bodies. Only scalar summaries
// survive the call; startup never requests the entire decision journal.
func (m *Manager) plannerDecisionBatch(ctx context.Context, backing store.PlannerStore, since time.Time) ([]store.PlannerDecision, error) {
	m.planner.decisionReadMu.Lock()
	defer m.planner.decisionReadMu.Unlock()
	b := planner.BudgetFromContext(ctx)
	if b.Check() {
		return nil, nil
	}
	read := func(limit int) ([]store.PlannerDecision, error) {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		started := time.Now()
		rows, err := backing.ListPlannerDecisions(ctx, since, limit)
		elapsed := max(time.Since(started), planner.ClockResolution())
		runtime.ReadMemStats(&after)
		if len(rows) > 0 {
			m.planner.decisionReadBytes = max(m.planner.decisionReadBytes, (after.TotalAlloc-before.TotalAlloc)/uint64(len(rows)))
			m.planner.decisionReadTime = max(m.planner.decisionReadTime, elapsed/time.Duration(len(rows)))
		}
		return rows, err
	}
	if m.planner.decisionReadBytes == 0 {
		sample, err := read(1)
		if err != nil || len(sample) == 0 {
			return sample, err
		}
		if b.Check() {
			return sample, nil
		}
	}
	memory := b.MemoryRemaining()
	if memory == 0 {
		return nil, nil
	}
	allowance := min(memory/max(1, m.planner.decisionReadBytes), uint64(m.plannerEvidenceCapacity()))
	maxInt := uint64(^uint(0) >> 1)
	allowance = min(allowance, maxInt)
	if b != nil && !b.Deadline().IsZero() && m.planner.decisionReadTime > 0 {
		remaining := time.Until(b.Deadline())
		if remaining <= 0 {
			return nil, nil
		}
		allowance = min(allowance, uint64(remaining/m.planner.decisionReadTime))
	}
	if allowance == 0 {
		return nil, nil
	}
	return read(int(allowance))
}

// Evidence is bounded by advertised target/model pairs and concurrency classes.
// Queue length and journal size cannot grow caches.
func (m *Manager) plannerEvidenceCapacity() int {
	targets := m.Targets()
	models := map[string]bool{}
	for _, t := range targets {
		for _, model := range t.Models {
			models[model] = true
		}
		for model := range t.ModelPools {
			models[model] = true
		}
	}
	pairs := max(1, len(targets)) * max(1, len(models))
	// Every advertised concurrency is a distinct measured throughput class.
	// Reserve its endpoints as well as the target/model phase observations.
	for _, target := range targets {
		for _, pool := range target.ModelPools {
			pairs += max(0, pool.Slots)
		}
	}
	// A change/dispersion estimate needs previous and current observations.
	// These are the two endpoints of each measured evidence pair, not a tuned
	// history depth.
	return pairs + pairs
}
