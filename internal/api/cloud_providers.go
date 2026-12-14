package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func (s *Server) cloudProviderRoutes() {
	s.mux.HandleFunc("GET /api/v1/admin/cloud-providers", s.handleCloudProviders)
	s.mux.HandleFunc("GET /api/v1/admin/cloud-providers/{id}", s.handleCloudProviders)
	s.mux.HandleFunc("PUT /api/v1/admin/cloud-providers/{id}", s.handleCloudProviders)
	s.mux.HandleFunc("DELETE /api/v1/admin/cloud-providers/{id}", s.handleCloudProviders)
	s.mux.HandleFunc("POST /api/v1/admin/cloud-providers/{id}/test", s.handleCloudProviderTest)
	s.mux.HandleFunc("POST /api/v1/admin/cloud-providers/{id}/catalog", s.handleCloudProviderCatalog)
	s.mux.HandleFunc("POST /api/v1/admin/cloud-providers/{id}/grant", s.handleCloudProviderGrant)
}

func (s *Server) cloudAdmin(w http.ResponseWriter, r *http.Request) (Principal, bool) {
	p, ok := s.requireAdmin(w, r)
	if !ok {
		return p, false
	}
	if r.Method != http.MethodGet && strings.TrimSpace(r.Header.Get("Idempotency-Key")) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key is required"})
		return p, false
	}
	return p, true
}
func cloudAPIError(w http.ResponseWriter, err error) {
	code, message := http.StatusInternalServerError, "cloud provider operation failed"
	if errors.Is(err, store.ErrNotFound) {
		code, message = http.StatusNotFound, "cloud provider not found"
	}
	writeJSON(w, code, map[string]string{"error": message})
}
func (s *Server) auditCloud(r *http.Request, p Principal, action, id string, detail any) {
	payload, _ := json.Marshal(map[string]any{"provider_id": id, "change": detail})
	_ = s.workloadStore.AppendAuditEvent(r.Context(), &domain.AuditEvent{ID: "evt-" + randomSecret()[:24], Timestamp: time.Now().UTC(), ActorID: p.ID, Type: "cloud_provider." + action, Severity: "info", Payload: payload})
}
func (s *Server) handleCloudProviders(w http.ResponseWriter, r *http.Request) {
	p, ok := s.cloudAdmin(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if r.Method == http.MethodGet {
		if id != "" {
			provider, err := s.cloudProviders.Get(r.Context(), id)
			if err != nil {
				cloudAPIError(w, err)
				return
			}
			status, err := s.cloudProviders.Status(r.Context(), provider)
			if err != nil {
				cloudAPIError(w, err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"provider": status})
			return
		}
		providers, err := s.cloudProviders.List(r.Context())
		if err != nil {
			cloudAPIError(w, err)
			return
		}
		statuses := make([]any, 0, len(providers))
		for _, provider := range providers {
			status, err := s.cloudProviders.Status(r.Context(), provider)
			if err != nil {
				cloudAPIError(w, err)
				return
			}
			statuses = append(statuses, status)
		}
		writeJSON(w, http.StatusOK, map[string]any{"providers": statuses})
		return
	}
	s.cloudMutationMu.Lock()
	defer s.cloudMutationMu.Unlock()
	if r.Method == http.MethodDelete {
		if err := s.cloudProviders.Disable(r.Context(), id); err != nil {
			cloudAPIError(w, err)
			return
		}
		if s.workloads != nil {
			if err := s.workloads.ApplyCloudProviders(r.Context()); err != nil {
				cloudAPIError(w, err)
				return
			}
		}
		s.auditCloud(r, p, "deleted", id, map[string]bool{"enabled": false})
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "enabled": false})
		return
	}
	// api_key is never part of the persisted provider type or audit payload.
	var body struct {
		Label          string                    `json:"label"`
		BaseURL        string                    `json:"base_url"`
		Enabled        bool                      `json:"enabled"`
		Slots          int                       `json:"slots"`
		Models         []domain.CloudModel       `json:"models"`
		DailyCapUSD    domain.USD                `json:"daily_cap_usd"`
		APIKey         string                    `json:"api_key"`
		PricingSource  domain.CloudPricingSource `json:"pricing_source"`
		AutoAddMatched bool                      `json:"auto_add_matched"`
	}
	if err := decodeJSONLimit(r, &body, 128<<10); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid provider JSON; USD values support at most six decimal places"})
		return
	}
	provider := domain.CloudProvider{ID: id, Label: body.Label, BaseURL: strings.TrimRight(body.BaseURL, "/"), Enabled: body.Enabled, Slots: body.Slots, Models: body.Models, DailyCapUSD: body.DailyCapUSD, PricingSource: body.PricingSource}
	provider, err := s.cloudProviders.PutWithAutoAdd(r.Context(), provider, body.APIKey, body.AutoAddMatched)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if s.workloads != nil {
		if err := s.workloads.ApplyCloudProviders(r.Context()); err != nil {
			cloudAPIError(w, err)
			return
		}
	}
	s.auditCloud(r, p, "updated", id, map[string]any{"label": provider.Label, "enabled": provider.Enabled, "slots": provider.Slots, "key_changed": body.APIKey != ""})
	status, err := s.cloudProviders.Status(r.Context(), provider)
	if err != nil {
		cloudAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"provider": status})
}
func (s *Server) handleCloudProviderCatalog(w http.ResponseWriter, r *http.Request) {
	p, ok := s.cloudAdmin(w, r)
	if !ok {
		return
	}
	var body struct {
		APIKey  string `json:"api_key"`
		BaseURL string `json:"base_url"`
	}
	if r.ContentLength != 0 {
		if err := decodeJSONLimit(r, &body, 16<<10); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid catalog JSON"})
			return
		}
	}
	result, err := s.cloudProviders.Catalog(r.Context(), r.PathValue("id"), body.APIKey, body.BaseURL)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			cloudAPIError(w, err)
		} else {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		}
		return
	}
	s.auditCloud(r, p, "catalog", r.PathValue("id"), map[string]int{"model_count": len(result.Models)})
	writeJSON(w, http.StatusOK, result)
}
func (s *Server) handleCloudProviderTest(w http.ResponseWriter, r *http.Request) {
	p, ok := s.cloudAdmin(w, r)
	if !ok {
		return
	}
	var body struct {
		APIKey  string `json:"api_key"`
		BaseURL string `json:"base_url"`
	}
	if r.ContentLength != 0 {
		if err := decodeJSONLimit(r, &body, 16<<10); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid test JSON"})
			return
		}
	}
	result, err := s.cloudProviders.Test(r.Context(), r.PathValue("id"), body.APIKey, body.BaseURL)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			cloudAPIError(w, err)
		} else {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		}
		return
	}
	s.auditCloud(r, p, "tested", r.PathValue("id"), map[string]int{"http_status": result.HTTPStatus})
	writeJSON(w, http.StatusOK, result)
}
func (s *Server) handleCloudProviderGrant(w http.ResponseWriter, r *http.Request) {
	p, ok := s.cloudAdmin(w, r)
	if !ok {
		return
	}
	var body struct {
		USD domain.USD `json:"usd"`
	}
	if err := decodeJSONLimit(r, &body, 4096); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid grant JSON"})
		return
	}
	if body.USD <= 0 || body.USD > 100*domain.USD(domain.MicrosPerUSD) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "usd must be greater than 0 and at most 100"})
		return
	}
	spend, err := s.cloudProviders.Grant(r.Context(), r.PathValue("id"), body.USD)
	if err != nil {
		cloudAPIError(w, err)
		return
	}
	s.auditCloud(r, p, "granted", r.PathValue("id"), map[string]int64{"granted_micros": int64(body.USD)})
	if s.workloads != nil {
		s.workloads.WakeCloudProviders()
	}
	writeJSON(w, http.StatusOK, map[string]any{"today": spend})
}
