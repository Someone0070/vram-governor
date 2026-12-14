package api

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"vram-governor/internal/store"
)

// CalibrationRun mirrors the node's atomic progress document.
type CalibrationRun struct {
	RunID      string           `json:"run_id"`
	StartedAt  time.Time        `json:"started_at"`
	Trigger    string           `json:"trigger"`
	Routes     []any            `json:"routes,omitempty"`
	Cards      []string         `json:"cards,omitempty"`
	Models     []map[string]any `json:"models,omitempty"`
	FinishedAt *time.Time       `json:"finished_at,omitempty"`
	Outcome    string           `json:"outcome,omitempty"`
	Error      string           `json:"error,omitempty"`
}

func (s *Server) recordCalibration(ctx context.Context, nodeID string, raw json.RawMessage) {
	var run CalibrationRun
	if json.Unmarshal(raw, &run) != nil || run.RunID == "" {
		return
	}
	s.calibrationMu.Lock()
	if s.calibrationRuns == nil {
		s.calibrationRuns = make(map[string][]CalibrationRun)
		s.calibrationLast = make(map[string]string)
	}
	// The node resends its progress file every heartbeat, also long after the
	// run ended; only a changed document is a new fact worth storing.
	if s.calibrationLast[nodeID] == string(raw) {
		s.calibrationMu.Unlock()
		return
	}
	s.calibrationLast[nodeID] = string(raw)
	rows := s.calibrationRuns[nodeID]
	found := false
	for i := range rows {
		if rows[i].RunID == run.RunID {
			rows[i] = run
			found = true
			break
		}
	}
	if !found {
		rows = append(rows, run)
		if len(rows) > 20 {
			rows = append([]CalibrationRun(nil), rows[len(rows)-20:]...)
		}
	}
	s.calibrationRuns[nodeID] = rows
	s.calibrationMu.Unlock()
	if durable, ok := s.workloadStore.(store.CalibrationHistoryStore); ok {
		if err := durable.UpsertCalibration(ctx, nodeID, run.RunID, run.StartedAt, run.FinishedAt, run.Outcome, raw); err != nil {
			s.log.Warn("calibration history persistence failed", "node_id", nodeID, "run_id", run.RunID, "error", err)
		}
	}
}

func (s *Server) calibrationSnapshot(nodeID string) []CalibrationRun {
	s.calibrationMu.RLock()
	defer s.calibrationMu.RUnlock()
	return append([]CalibrationRun(nil), s.calibrationRuns[nodeID]...)
}

func (s *Server) handleNodeCalibrations(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	rows := s.calibrationSnapshot(id)
	if durable, ok := s.workloadStore.(store.CalibrationHistoryStore); ok {
		if rawRows, err := durable.ListCalibrations(r.Context(), id, 20); err == nil {
			rows = rows[:0]
			for _, raw := range rawRows {
				var run CalibrationRun
				if json.Unmarshal(raw, &run) == nil {
					rows = append(rows, run)
				}
			}
		} else {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "calibration history unavailable"})
			return
		}
	}
	var active *CalibrationRun
	if len(rows) > 0 && rows[len(rows)-1].Outcome == "running" {
		active = &rows[len(rows)-1]
	}
	writeJSON(w, http.StatusOK, map[string]any{"active": active, "history": rows})
}
