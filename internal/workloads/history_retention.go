package workloads

import (
	"context"
	"log/slog"
	"time"

	"vram-governor/internal/store"
)

const DefaultHistoryRetentionDays = 7

// HistoryRetentionDays keeps configuration semantics consistent: an omitted
// value defaults to one week, zero disables deletion, and invalid values fail
// closed.
func HistoryRetentionDays(configured *int) (int, bool) {
	if configured == nil {
		return DefaultHistoryRetentionDays, true
	}
	if *configured < 0 || *configured > 36500 {
		return 0, false
	}
	return *configured, *configured > 0
}

// RunHistoryRetentionPass is the bounded operation for the controller's
// maintenance cadence. Callers supply their cadence and configured age; this
// function caps each pass, logs the deletion count, and leaves backlog for a
// later pass.
func RunHistoryRetentionPass(ctx context.Context, logger *slog.Logger, backing store.WorkloadHistoryRetentionStore, configuredDays *int, now time.Time) (int, error) {
	days, enabled := HistoryRetentionDays(configuredDays)
	if !enabled || backing == nil {
		return 0, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cutoff := now.UTC().Add(-time.Duration(days) * 24 * time.Hour)
	limit := store.WorkloadHistoryRetentionBatchLimit
	workloadsDeleted, err := backing.PruneFinishedWorkloads(ctx, cutoff, limit)
	if err != nil {
		if logger != nil {
			logger.Warn("workload history retention pass failed", "workloads_deleted", workloadsDeleted, "error", err)
		}
		return workloadsDeleted, err
	}
	plannerActions, err := backing.PrunePlannerActions(ctx, cutoff, limit)
	plannerDecisions := 0
	if err == nil {
		plannerDecisions, err = backing.PrunePlannerDecisions(ctx, cutoff, limit)
	}
	controller := store.ControllerRetentionResult{}
	if err == nil {
		// The existing controller pruner subtracts FleetHistoryWindow from its
		// time argument. Shift it so its age boundary equals this pass cutoff;
		// it still protects live references and its required evidence samples.
		controller, err = backing.PruneControllerHistory(ctx, cutoff.Add(store.FleetHistoryWindow), limit)
	}
	if err != nil {
		if logger != nil {
			logger.Warn("workload history retention pass failed", "workloads_deleted", workloadsDeleted, "planner_actions_deleted", plannerActions, "planner_decisions_deleted", plannerDecisions, "node_commands_deleted", controller.NodeCommands, "residency_transitions_deleted", controller.ResidencyTransitions, "error", err)
		}
		return workloadsDeleted, err
	}
	if logger != nil {
		logger.Info("workload history retention pass", "workloads_deleted", workloadsDeleted, "planner_actions_deleted", plannerActions, "planner_decisions_deleted", plannerDecisions, "node_commands_deleted", controller.NodeCommands, "residency_transitions_deleted", controller.ResidencyTransitions, "history_days", days)
	}
	return workloadsDeleted, nil
}
