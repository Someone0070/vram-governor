package workloads

import (
	"context"
	"sort"
	"strings"
	"time"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func (m *Manager) PlannerStatus(ctx context.Context) (map[string]any, error) {
	if !m.planner.mu.TryLock() {
		runtime := store.PlannerRuntime{Mode: "shadow", DiskMode: "shadow", Objective: planner.Throughput}
		if cached := m.planner.statusRuntime.Load(); cached != nil {
			runtime = *cached
		}
		result := plannerStatusBase(runtime)
		result["progress"] = m.ProgressStatus()
		result["healthy"] = false
		result["health_reason"] = "planner state unavailable"
		if err := m.plannerActionStatus(ctx, result); err != nil {
			return nil, err
		}
		return result, nil
	}
	runtime := m.plannerRuntimeLocked()
	health := m.plannerHealthLocked()
	m.planner.mu.Unlock()
	result := plannerStatusBase(runtime)
	m.planner.mu.Lock()
	backoff := map[string]string{}
	for key, reason := range m.planner.unusable {
		backoff[key] = reason
	}
	m.planner.mu.Unlock()
	result["unusable_options"] = backoff
	result["progress"] = m.ProgressStatus()
	for key, value := range health {
		result[key] = value
	}
	// Action failures remain visible even when planner health is degraded.
	margin, n, err := m.PlannerPredictionError(ctx)
	if err != nil {
		return nil, err
	}
	result["prediction_error"] = margin
	result["scored_decisions"] = n
	result["placement_prediction_checks"] = m.plannerPlacementChecks()
	for key, value := range m.PlannerHealth() {
		result[key] = value
	}
	if err := m.plannerActionStatus(ctx, result); err != nil {
		return nil, err
	}
	if backing, ok := m.store.(store.PlannerStore); ok {
		rows, err := backing.ListPlannerDecisions(ctx, time.Time{}, 1)
		if err != nil {
			return nil, err
		}
		if len(rows) > 0 {
			result["current_plan"] = rows[0]
		}
	}
	return result, nil
}

func plannerStatusBase(runtime store.PlannerRuntime) map[string]any {
	reasons := []string{}
	if runtime.Mode == "off" {
		for model, reason := range runtime.ShadowModels {
			if strings.HasPrefix(reason, "progress watchdog:") {
				reasons = append(reasons, model+": "+reason)
			}
		}
	}
	sort.Strings(reasons)
	return map[string]any{"mode_reason": strings.Join(reasons, "; "), "mode": runtime.Mode, "disk_mode": runtime.DiskMode, "objective": runtime.Objective.Effective(), "live_models": runtime.LiveModels, "shadow_models": runtime.ShadowModels, "prediction_error": 0.0, "scored_decisions": 0, "in_flight_actions": []store.PlannerAction{}, "last_actions": []store.PlannerAction{}, "current_plan": nil, "placement_prediction_checks": []PlacementPredictionCheck{}}
}

// Durable start failures remain visible while the planning lock is busy.
func (m *Manager) plannerActionStatus(ctx context.Context, result map[string]any) error {
	if backing, ok := m.store.(store.PlannerExecutorStore); ok {
		pending, err := backing.ListPlannerActions(ctx, true, 0)
		if err != nil {
			return err
		}
		result["in_flight_actions"] = pending
		recent, err := backing.ListPlannerActions(ctx, false, 20)
		if err != nil {
			return err
		}
		result["last_actions"] = recent
	}
	return nil
}
