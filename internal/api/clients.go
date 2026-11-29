package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

type clientPauseRequest struct {
	Until   *time.Time `json:"until"`
	Minutes *int       `json:"minutes"`
	Reason  string     `json:"reason"`
}

func (s *Server) handleAdminClients(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	if s.workloads == nil {
		clientPauseError(w, workloads.ErrClientPauseUnavailable)
		return
	}
	clients, err := s.workloads.ListClients(r.Context(), "")
	if err != nil {
		clientPauseError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string][]workloads.Client{"clients": clients})
}

func (s *Server) handleAdminClientPause(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}
	if s.workloads == nil {
		clientPauseError(w, workloads.ErrClientPauseUnavailable)
		return
	}
	principal := strings.TrimSpace(r.PathValue("principal"))
	if principal == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "principal is required"})
		return
	}
	if r.Method == http.MethodDelete {
		if err := s.workloads.ResumeClient(r.Context(), principal, actor.ID); err != nil {
			clientPauseError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}

	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key is required"})
		return
	}
	var body *clientPauseRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil || body == nil || decoder.Decode(new(json.RawMessage)) != io.EOF {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid client pause body"})
		return
	}
	now := time.Now().UTC()
	switch {
	case body.Until != nil && body.Minutes != nil:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "provide until or minutes, not both"})
		return
	case body.Until != nil && !body.Until.After(now):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "until must be in the future"})
		return
	case body.Minutes != nil && *body.Minutes <= 0:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "minutes must be positive"})
		return
	}
	until := body.Until
	if until != nil {
		utc := until.UTC()
		until, body.Until = &utc, &utc
	}
	if body.Minutes != nil {
		const maxPauseMinutes = 30 * 24 * 60
		minutes := min(*body.Minutes, maxPauseMinutes)
		deadline := now.Add(time.Duration(minutes) * time.Minute)
		until = &deadline
	}
	input, _ := json.Marshal(struct {
		Principal string
		Actor     string
		clientPauseRequest
	}{principal, actor.ID, *body})
	hash := sha256.Sum256(input)
	pause := store.ClientPause{PrincipalID: principal, PausedUntil: until, SetBy: actor.ID, SetAt: now, Reason: body.Reason}
	if err := s.workloads.PutClientPause(r.Context(), pause, key, hex.EncodeToString(hash[:])); err != nil {
		clientPauseError(w, err)
		return
	}
	clients, err := s.workloads.ListClients(r.Context(), principal)
	if err != nil {
		clientPauseError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, clients[0])
}

func clientPauseError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, workloads.ErrClientPinnedByConfig), errors.Is(err, store.ErrClientPauseKeyConflict):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
	case errors.Is(err, workloads.ErrClientPauseUnavailable):
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "client pause operation failed"})
	}
}
