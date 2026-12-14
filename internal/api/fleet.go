package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"vram-governor/internal/store"
	"vram-governor/internal/trace"
)

func (s *Server) handleAdminTrace(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	backing, ok := s.workloadStore.(store.TraceStore)
	if !ok {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "trace store unavailable"})
		return
	}
	since := time.Time{}
	until := time.Now().UTC()
	for key, dest := range map[string]*time.Time{"since": &since, "until": &until} {
		if value := r.URL.Query().Get(key); value != "" {
			parsed, err := time.Parse(time.RFC3339Nano, value)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": key + " must be RFC3339"})
				return
			}
			*dest = parsed
		}
	}
	if !until.After(since) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "until must be after since"})
		return
	}
	// Load history follows the fleet reader window; publish its boundary so an
	// older workload trace is never mistaken for a complete load journal.
	w.Header().Set("X-Residency-History-Since", time.Now().UTC().Add(-store.FleetHistoryWindow).Format(time.RFC3339Nano))
	// Declare a trailer before streaming: failed exports must not look complete.
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Trailer", "X-Trace-Complete")
	if err := trace.Export(r.Context(), backing, since, until, w); err != nil {
		w.Header().Set("X-Trace-Complete", "false")
		s.log.Warn("trace export interrupted", "error", err)
		return
	}
	// The audit API supports at most 1000 events per read. Isolate watchdog
	// events by owner so workload traffic cannot displace progress evidence.
	events, err := s.workloadStore.ListAuditEvents(r.Context(), "progress-watchdog", 1000)
	if err != nil {
		w.Header().Set("X-Trace-Complete", "false")
		return
	}
	encoder := json.NewEncoder(w)
	for i := len(events) - 1; i >= 0; i-- {
		event := events[i]
		if event.Timestamp.Before(since) || !event.Timestamp.Before(until) || !strings.HasPrefix(event.Type, "progress.") {
			continue
		}
		if err := encoder.Encode(map[string]any{"type": "progress", "event": event}); err != nil {
			w.Header().Set("X-Trace-Complete", "false")
			return
		}
	}
	if len(events) == 1000 && events[len(events)-1].Timestamp.After(since) {
		w.Header().Set("X-Trace-Complete", "false")
		return
	}
	w.Header().Set("X-Trace-Complete", "true")
}
func (s *Server) handleAdminFleet(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	window := time.Hour
	switch r.URL.Query().Get("window") {
	case "", "1h":
	case "6h":
		window = 6 * time.Hour
	case "24h":
		window = store.FleetHistoryWindow
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "window must be 1h, 6h or 24h"})
		return
	}
	backing, ok := s.workloadStore.(store.TraceStore)
	if !ok {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "fleet store unavailable"})
		return
	}
	nodes, err := s.nodes.ListNodes(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "fleet inventory unavailable"})
		return
	}
	result, err := s.workloads.FleetSnapshot(r.Context(), backing, nodes, time.Now().UTC(), window)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "fleet snapshot unavailable"})
		return
	}
	activeCalibrations := map[string]any{}
	for _, node := range nodes {
		runs := s.calibrationSnapshot(node.ID)
		if len(runs) > 0 && runs[len(runs)-1].Outcome == "running" {
			activeCalibrations[node.ID] = map[string]any{"run_id": runs[len(runs)-1].RunID, "trigger": runs[len(runs)-1].Trigger, "cards": runs[len(runs)-1].Cards, "models": runs[len(runs)-1].Models, "started_at": runs[len(runs)-1].StartedAt}
		}
	}
	result.ActiveCalibrations = activeCalibrations
	if s.workloads != nil {
		result.Planner, err = s.workloads.PlannerStatus(r.Context())
		if err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "planner snapshot unavailable"})
			return
		}
	}
	result.RAM, err = s.ramSnapshot(r.Context())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "RAM inventory unavailable"})
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, result)
}
