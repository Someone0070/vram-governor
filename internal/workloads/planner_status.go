package workloads

import (
	"context"
	"time"
	"vram-governor/internal/store"
)

func (m *Manager) PlannerStatus(ctx context.Context) (map[string]any, error) {
	runtime := m.PlannerRuntime()
	margin, n, err := m.PlannerPredictionError(ctx)
	if err != nil {
		return nil, err
	}
	result := map[string]any{"mode": runtime.Mode, "disk_mode": runtime.DiskMode, "objective": runtime.Objective.Effective(), "live_models": runtime.LiveModels, "shadow_models": runtime.ShadowModels, "prediction_error": margin, "scored_decisions": n, "in_flight_actions": []store.PlannerAction{}, "last_actions": []store.PlannerAction{}, "current_plan": nil}
	if backing, ok := m.store.(store.PlannerExecutorStore); ok {
		pending, err := backing.ListPlannerActions(ctx, true, 0)
		if err != nil {
			return nil, err
		}
		result["in_flight_actions"] = pending
		recent, err := backing.ListPlannerActions(ctx, false, 20)
		if err != nil {
			return nil, err
		}
		result["last_actions"] = recent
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
