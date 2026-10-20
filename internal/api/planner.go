package api

import (
	"net/http"
	"time"
	"vram-governor/internal/store"
)

func (s *Server) handlePlanner(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	mode := "off"
	if s.workloads != nil {
		mode = s.workloads.PlannerMode()
	}
	result := map[string]any{"mode": mode, "enabled": mode == "shadow", "latest_plan": nil, "reasons": []string{}, "predicted_gain_seconds": 0}
	if backing, ok := s.workloadStore.(store.PlannerStore); ok {
		rows, err := backing.ListPlannerDecisions(r.Context(), time.Time{}, 1)
		if err != nil {
			writeJSON(w, 503, map[string]string{"error": err.Error()})
			return
		}
		if len(rows) > 0 {
			d := rows[0]
			result["latest_plan"] = d
			result["reasons"] = d.Reasons
			result["predicted_gain_seconds"] = d.KeepMakespan - d.PredictedMakespan
		}
	}
	writeJSON(w, 200, result)
}
func (s *Server) handlePlannerDecisions(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	since := time.Time{}
	if raw := r.URL.Query().Get("since"); raw != "" {
		var err error
		since, err = time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			writeJSON(w, 400, map[string]string{"error": "since must be RFC3339"})
			return
		}
	}
	backing, ok := s.workloadStore.(store.PlannerStore)
	if !ok {
		writeJSON(w, 503, map[string]string{"error": "planner store unavailable"})
		return
	}
	rows, err := backing.ListPlannerDecisions(r.Context(), since, 1000)
	if err != nil {
		writeJSON(w, 503, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, rows)
}
