package api

import (
	"encoding/json"
	"io"
	"net/http"
	"time"
	"vram-governor/internal/planner"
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
	result := map[string]any{"mode": mode, "objective": planner.Throughput, "enabled": mode != "off", "latest_plan": nil, "reasons": []string{}, "predicted_gain_seconds": 0}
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
	if s.workloads != nil {
		result["runtime_cache_evidence"] = s.workloads.RuntimeCacheEvidence()
		view, err := s.workloads.PlannerStatus(r.Context())
		if err != nil {
			writeJSON(w, 503, map[string]string{"error": err.Error()})
			return
		}
		for key, value := range view {
			result[key] = value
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

func (s *Server) handlePlannerUpdate(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	if s.workloads == nil {
		writeJSON(w, 503, map[string]string{"error": "planner unavailable"})
		return
	}
	var body struct {
		DiskMode   *string           `json:"disk_mode"`
		Objective  planner.Objective `json:"objective"`
		Mode       string            `json:"mode"`
		LiveModels []string          `json:"live_models"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 65536))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid planner settings"})
		return
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		writeJSON(w, 400, map[string]string{"error": "expected one JSON object"})
		return
	}
	current := s.workloads.PlannerRuntime()
	if body.Mode == "" {
		body.Mode = current.Mode
	}
	if body.LiveModels == nil {
		body.LiveModels = current.LiveModels
	}
	if body.Objective == "" {
		body.Objective = current.Objective.Effective()
	}
	if !body.Objective.Valid() {
		writeJSON(w, 400, map[string]string{"error": "objective must be throughput or latency"})
		return
	}
	if err := s.workloads.SetPlannerSettings(r.Context(), body.Mode, body.LiveModels, body.DiskMode, body.Objective); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	s.handlePlanner(w, r)
}
