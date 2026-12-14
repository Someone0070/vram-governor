package api

import (
	"context"
	"net/http"
	"sync"
	"time"

	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

type controllerHistoryStatus struct {
	mu       sync.Mutex
	LastPass *time.Time                      `json:"last_pass,omitempty"`
	Deleted  store.ControllerRetentionResult `json:"deleted"`
	Total    store.ControllerRetentionResult `json:"total"`
	Error    string                          `json:"error,omitempty"`
}

func (s *Server) handleControllerHistory(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	s.controllerHistory.mu.Lock()
	defer s.controllerHistory.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"last_pass": s.controllerHistory.LastPass, "deleted": s.controllerHistory.Deleted,
		"total": s.controllerHistory.Total, "error": s.controllerHistory.Error,
		"duration_samples": store.DurationEvidenceSamples, "admin_history_rows": store.ControllerHistoryLimit,
		"fleet_load_history_seconds": store.FleetHistoryWindow.Seconds(),
	})
}
func (s *Server) pruneControllerHistory(ctx context.Context) {
	backing, ok := s.workloadStore.(store.ControllerHistoryStore)
	if !ok {
		return
	}
	// Building the keep set alone takes 3-5 s on the production journals; 5 s
	// for the whole pass failed it every time (2026-11-29).
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	now := time.Now().UTC()
	// One pass is one bounded transaction per journal, using the largest admin
	// page as the upper bound; PostgreSQL caps batches at 250 rows. Backlog drains over successive controller passes.
	result, err := backing.PruneControllerHistory(ctx, now, store.ControllerHistoryLimit)
	s.controllerHistory.mu.Lock()
	s.controllerHistory.LastPass = &now
	s.controllerHistory.Deleted = result
	s.controllerHistory.Total.NodeCommands += result.NodeCommands
	s.controllerHistory.Total.ResidencyTransitions += result.ResidencyTransitions
	s.controllerHistory.Error = ""
	if err != nil {
		s.controllerHistory.Error = err.Error()
	}
	s.controllerHistory.mu.Unlock()
	if err != nil {
		s.log.Warn("controller history retention skipped", "error", err)
		return
	}
	s.log.Info("controller history retention", "node_commands_deleted", result.NodeCommands, "residency_transitions_deleted", result.ResidencyTransitions, "error", err)
}

func (s *Server) workloadRetentionDays(raw *int, defaultDays int, key string) (int, bool) {
	if raw == nil {
		return defaultDays, true
	}
	if *raw < 0 || *raw > 36500 {
		s.log.Warn("workload retention disabled by invalid configuration", "setting", key, "days", *raw)
		return 0, false
	}
	return *raw, *raw > 0
}

func (s *Server) pruneWorkloadPayloads(ctx context.Context) {
	backing, ok := s.workloadStore.(store.WorkloadPayloadRetentionStore)
	if !ok {
		return
	}
	payloadDays, payloadEnabled := s.workloadRetentionDays(s.cfg.Workloads.Retention.PayloadDays, 30, "workloads.retention.payload_days")
	decisionDays, decisionEnabled := s.workloadRetentionDays(s.cfg.Workloads.Retention.PlannerDecisionDays, 14, "workloads.retention.planner_decision_days")
	if !payloadEnabled && !decisionEnabled {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	now := time.Now().UTC()
	result := store.PayloadRetentionResult{}
	var err error
	if payloadEnabled {
		result.Workloads, err = backing.PruneWorkloadPayloads(ctx, now.Add(-time.Duration(payloadDays)*24*time.Hour), payloadDays, store.WorkloadPayloadRetentionBatchLimit)
	}
	if err == nil && decisionEnabled {
		result.PlannerDecisions, err = backing.PrunePlannerDecisions(ctx, now.Add(-time.Duration(decisionDays)*24*time.Hour), store.WorkloadPayloadRetentionBatchLimit)
	}
	if err != nil {
		s.log.Warn("workload payload retention pass failed", "workloads_stripped", result.Workloads, "planner_decisions_deleted", result.PlannerDecisions, "error", err)
		return
	}
	s.log.Info("workload payload retention pass", "workloads_stripped", result.Workloads, "planner_decisions_deleted", result.PlannerDecisions)
}

// pruneWorkloadHistory deletes finished jobs older than
// workloads.retention.history_days (default 7; owner: "maybe a week"). The
// pass existed but was never called, so nothing was deleted (2026-11-22).
func (s *Server) pruneWorkloadHistory(ctx context.Context) {
	backing, ok := s.workloadStore.(store.WorkloadHistoryRetentionStore)
	if !ok {
		return
	}
	if _, err := workloads.RunHistoryRetentionPass(ctx, s.log, backing, s.cfg.Workloads.Retention.HistoryDays, time.Now()); err != nil {
		s.log.Warn("workload history retention pass failed", "error", err)
	}
}

func (s *Server) controllerHistoryLoop() {
	defer s.recoveryWG.Done()
	// Reuse the configured controller liveness cadence. This is a maintenance
	// scheduling budget, not a retention age; slow/offline nodes remain protected.
	cadence := time.Duration(s.cfg.Liveness.LostAfterSeconds) * time.Second
	if cadence <= 0 {
		cadence = store.FleetHistoryWindow
	}
	ticker := time.NewTicker(cadence)
	defer ticker.Stop()
	for {
		select {
		case <-s.recoveryCtx.Done():
			return
		case <-ticker.C:
			s.pruneControllerHistory(s.recoveryCtx)
			s.pruneWorkloadPayloads(s.recoveryCtx)
			s.pruneWorkloadHistory(s.recoveryCtx)
		}
	}
}
