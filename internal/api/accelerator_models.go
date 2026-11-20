package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func offeredAcceleratorModels(targets []workloads.Target, acceleratorID string) []string {
	set := make(map[string]struct{})
	for _, target := range targets {
		if !target.Enabled || !strings.EqualFold(target.Adapter, "llamacpp") {
			continue
		}
		uses := target.AcceleratorID == acceleratorID
		for _, id := range target.CompanionAcceleratorIDs {
			uses = uses || id == acceleratorID
		}
		if !uses {
			continue
		}
		for _, model := range target.Models {
			if model != "" {
				set[model] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(set))
	for model := range set {
		out = append(out, model)
	}
	sort.Strings(out)
	return out
}

func (s *Server) handleAdminGetAcceleratorModels(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	backend, ok := s.workloadStore.(store.AcceleratorModelsStore)
	if !ok {
		http.Error(w, "accelerator models are unavailable", http.StatusServiceUnavailable)
		return
	}
	id := r.PathValue("id")
	if !s.acceleratorExists(r, id) {
		http.NotFound(w, r)
		return
	}
	row, err := backend.GetAcceleratorModels(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		row = &store.AcceleratorModels{AcceleratorID: id, Models: []string{}}
	} else if err != nil {
		http.Error(w, "could not read accelerator models", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"accelerator_id": row.AcceleratorID, "models": row.Models, "offered": offeredAcceleratorModels(s.workloads.Targets(), id), "set_by": row.SetBy, "set_at": row.SetAt})
}

func (s *Server) handleAdminListAcceleratorModels(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	backend, ok := s.workloadStore.(store.AcceleratorModelsStore)
	if !ok {
		http.Error(w, "accelerator models are unavailable", http.StatusServiceUnavailable)
		return
	}
	rows, err := backend.ListAcceleratorModels(r.Context())
	if err != nil {
		http.Error(w, "could not list accelerator models", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, jsonSlice(rows))
}

func (s *Server) handleAdminPutAcceleratorModels(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}
	backend, ok := s.workloadStore.(store.AcceleratorModelsStore)
	if !ok || s.workloads == nil {
		http.Error(w, "accelerator models are unavailable", http.StatusServiceUnavailable)
		return
	}
	id := r.PathValue("id")
	if !s.acceleratorExists(r, id) {
		http.NotFound(w, r)
		return
	}
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		http.Error(w, "Idempotency-Key is required", http.StatusBadRequest)
		return
	}
	var body struct {
		Models *[]string `json:"models"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil || body.Models == nil {
		http.Error(w, "models must be an array", http.StatusBadRequest)
		return
	}
	if len(*body.Models) > 64 {
		http.Error(w, "models must contain at most 64 entries", http.StatusBadRequest)
		return
	}
	seen := make(map[string]struct{}, len(*body.Models))
	for _, model := range *body.Models {
		if strings.TrimSpace(model) == "" || utf8.RuneCountInString(model) > 200 {
			http.Error(w, "model names must be non-empty strings of at most 200 characters", http.StatusBadRequest)
			return
		}
		if _, exists := seen[model]; exists {
			http.Error(w, "models must be unique", http.StatusBadRequest)
			return
		}
		seen[model] = struct{}{}
	}
	row, err := backend.PutAcceleratorModels(r.Context(), &store.AcceleratorModels{AcceleratorID: id, Models: *body.Models, SetBy: principal.ID, SetAt: time.Now().UTC()}, key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if rows, listErr := backend.ListAcceleratorModels(r.Context()); listErr == nil {
		s.workloads.SetAcceleratorModels(rows)
	} else {
		http.Error(w, "model list saved but scheduler refresh failed", http.StatusServiceUnavailable)
		return
	}
	payload, _ := json.Marshal(map[string]any{"accelerator_id": id, "models": row.Models})
	_ = s.workloadStore.AppendAuditEvent(r.Context(), &domain.AuditEvent{ID: "evt-" + randomSecret()[:24], Timestamp: row.SetAt, ActorID: principal.ID, Type: "accelerator.models.changed", Severity: "info", Payload: payload})
	writeJSON(w, http.StatusOK, row)
}
