package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func (s *Server) handleCreateInstance(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	if s.workloads == nil {
		writeJSON(w, 503, map[string]string{"error": "workload manager unavailable"})
		return
	}
	var request struct {
		domain.InstanceSpec
		Force bool `json:"force"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	if request.Probe {
		writeJSON(w, 400, map[string]string{"error": "probe instances are managed by the controller"})
		return
	}
	if err := request.InstanceSpec.Validate(false); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	resolved, err := s.workloads.ResolveInstance(r.Context(), request.InstanceSpec, "instance-resolve:"+newCommandID())
	if err != nil {
		writeJSON(w, 422, map[string]string{"error": err.Error()})
		return
	}
	instance, err := s.workloads.CreateInstance(r.Context(), resolved, request.Force)
	if err != nil {
		var fit *workloads.InstanceFitError
		if errors.As(err, &fit) {
			writeJSON(w, 422, map[string]any{"error": fit.Error(), "prediction": fit.Prediction})
			return
		}
		writeJSON(w, 409, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, instance)
}
func (s *Server) handleListInstances(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	if s.workloads == nil {
		writeJSON(w, 503, map[string]string{"error": "workload manager unavailable"})
		return
	}
	rows, err := s.workloads.ListInstances(r.Context())
	if err != nil {
		writeJSON(w, 503, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, rows)
}
func (s *Server) handleDeleteInstance(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	if s.workloads == nil {
		writeJSON(w, 503, map[string]string{"error": "workload manager unavailable"})
		return
	}
	row, err := s.workloads.StopInstance(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]string{"error": "instance not found"})
		return
	}
	if err != nil {
		writeJSON(w, 409, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 202, row)
}
func (s *Server) handleProbes(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	if s.workloads == nil {
		writeJSON(w, 503, map[string]string{"error": "workload manager unavailable"})
		return
	}
	writeJSON(w, 200, s.workloads.Probes(time.Now()))
}
