package api

import (
	"context"
	"net/http"
	"sync"
	"time"

	"vram-governor/internal/store"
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
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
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
		}
	}
}
