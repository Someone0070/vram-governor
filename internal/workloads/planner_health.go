package workloads

import (
	"context"
	"math"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
)

func (m *Manager) plannerHealthyLocked(now time.Time) bool {
	return m.planner.passError == "" && (m.planner.passStarted.IsZero() || m.planner.passExpected <= 0 || now.Sub(m.planner.passStarted) <= m.planner.passExpected)
}
func (m *Manager) PlannerHealth() map[string]any {
	if !m.planner.mu.TryLock() {
		return map[string]any{"healthy": false, "health_reason": "planner state unavailable"}
	}
	defer m.planner.mu.Unlock()
	return m.plannerHealthLocked()
}
func (m *Manager) plannerHealthLocked() map[string]any {
	healthy := m.plannerHealthyLocked(time.Now())
	reason := m.planner.passError
	if !healthy && reason == "" {
		reason = "pass exceeded measured expected duration"
	}
	return map[string]any{"healthy": healthy, "health_reason": reason, "pass_started_at": m.planner.passStarted, "last_completed_at": m.planner.passCompleted, "expected_pass_seconds": m.planner.passExpected.Seconds(), "budget_stop": m.planner.passStop, "evaluations": m.planner.passEvaluations, "no_search_reason": m.planner.passNoSearchReason, "eligible_candidates": append([]plannerEligibleCandidate{}, m.planner.candidateStatus.Candidates...), "queued_models": append([]plannerQueuedModel{}, m.planner.candidateStatus.QueuedModels...), "candidates_total": m.planner.candidateStatus.Total, "candidates_eligible": m.planner.candidateStatus.Eligible, "removed": append([]removedPlannerCandidate{}, m.planner.candidateStatus.Removed...), "floor_covered": m.planner.passFloorCovered, "floor_options": m.planner.passFloorOptions, "floor_complete": m.planner.passFloorComplete, "best_alternative_gain": m.planner.passBestAlternativeGain, "alternative_evaluated": m.planner.passAlternativeEvaluated}
}
func (m *Manager) beginPlannerPass(ctx context.Context) (context.Context, func(error)) {
	releaseMemory := planner.EnterPlanning()
	now := time.Now()
	resources := planner.HostResources()
	resourceTime := max(time.Since(now), planner.ClockResolution())
	targets := len(m.Targets())
	m.planner.mu.Lock()
	expected := m.planner.passCost.Mean + math.Sqrt(m.planner.passCost.PredictiveVariance())
	if expected <= 0 {
		expected = m.planner.queueIntervals.Mean
		if expected <= 0 {
			expected = (resourceTime * time.Duration(max(1, targets))).Seconds()
		}
	}
	m.planner.passStarted = now
	m.planner.passStop = ""
	m.planner.passNoSearchReason = "pass in progress before search"
	m.planner.passFloorComplete = false
	m.planner.passEvaluations, m.planner.passFloorCovered, m.planner.passFloorOptions = 0, 0, 0
	m.planner.passBestAlternativeGain, m.planner.passAlternativeEvaluated = 0, false
	m.planner.passExpected = time.Duration(expected * float64(time.Second))
	window := m.planner.queueIntervals.Mean
	m.planner.mu.Unlock()
	budget := planner.BudgetFromContext(ctx)
	if budget == nil {
		budget = planner.BeginMeasuredPass(ctx, resources)
	}
	m.planner.mu.Lock()
	budget.UseRecentCurve(m.planner.improvementCurve)
	budget.UseExplorationState(&m.planner.exploration)
	m.planner.mu.Unlock()
	if window > 0 {
		budget.LimitWindow(time.Duration(window * float64(time.Second)))
	}
	ctx = planner.WithPassBudget(ctx, budget)
	return ctx, func(err error) {
		defer releaseMemory()
		elapsed := max(time.Since(now), planner.ClockResolution()).Seconds()
		m.planner.mu.Lock()
		defer m.planner.mu.Unlock()
		m.planner.passStarted = time.Time{}
		m.planner.passCompleted = time.Now()
		if budget.Curve().Evaluations > 0 {
			m.planner.improvementCurve = budget.Curve()
		}
		m.planner.passCost = capability.Pool(m.planner.passCost, capability.Distribution{Mean: elapsed, Count: 1})
		m.planner.passExpected = time.Duration(m.planner.passCost.Mean * float64(time.Second))
		if budget.Reason() != "" {
			m.planner.passStop = budget.Reason()
		}
		if m.planner.passEvaluations == 0 {
			switch {
			case err != nil:
				m.planner.passNoSearchReason = "pass failed before evaluation: " + err.Error()
			case budget.Reason() != "":
				m.planner.passNoSearchReason = budget.Reason()
			case m.planner.passNoSearchReason == "pass in progress before search":
				m.planner.passNoSearchReason = "pass returned before search"
			}
		}
		m.planner.passError = ""
		if err != nil {
			m.planner.passError = err.Error()
		}
	}
}

// A completed stage measures additional pass cost. Extend the forecast only
// at stage completion; a stalled stage cannot refresh its own health deadline.
func (m *Manager) plannerProgress() {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	remaining := m.planner.passCost.Mean + math.Sqrt(m.planner.passCost.PredictiveVariance())
	if remaining <= 0 {
		remaining = m.planner.evaluationSamples.Mean
	}
	if remaining <= 0 {
		remaining = planner.ClockResolution().Seconds()
	}
	elapsed := time.Since(m.planner.passStarted)
	m.planner.passExpected = elapsed + max(elapsed, time.Duration(remaining*float64(time.Second)))
}
