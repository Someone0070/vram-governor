package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/workloads"
)

func (s *Server) heldAnswerTTL() time.Duration {
	if s.cfg.HeldAnswerTTL != "" {
		if d, err := time.ParseDuration(s.cfg.HeldAnswerTTL); err == nil && d > 0 {
			return d
		}
	}
	return 24 * time.Hour
}

func (s *Server) BeginDrain() {
	s.draining.Store(true)
	if s.workloads != nil {
		s.workloads.BeginDrain()
	}
}

// SocketHandler is installed only on the private Unix listener.
func (s *Server) SocketHandler() http.Handler {
	return s.edgeBoundary(s.securityMiddleware(s.mux), true)
}

func (s *Server) edgeBoundary(next http.Handler, trusted bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if trusted {
			r = r.WithContext(context.WithValue(r.Context(), trustedSocketKey{}, true))
			if host, _, err := net.SplitHostPort(r.Header.Get("X-VRAM-Edge-Remote")); err == nil && net.ParseIP(host) != nil {
				r.RemoteAddr = r.Header.Get("X-VRAM-Edge-Remote")
			}
		}
		if !trusted {
			for k := range r.Header {
				if strings.HasPrefix(strings.ToLower(k), "x-vram-edge-") {
					delete(r.Header, k)
				}
			}
		}
		if s.draining.Load() {
			w.Header().Set("X-VRAM-Core-Draining", "1")
			http.Error(w, "core draining", http.StatusServiceUnavailable)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func edgeDelivered(r *http.Request) (*domain.EdgeDelivered, error) {
	value := r.Header.Get("X-VRAM-Edge-Delivered")
	if value == "" {
		return nil, nil
	}
	b, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return nil, err
	}
	return workloads.DecodeDelivered(b)
}

func (s *Server) handleHeldInference(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	if s.workloadsUnavailable(w) {
		return
	}
	count, err := s.workloads.HeldInferenceCount(r.Context())
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": "held answer count unavailable"})
		return
	}
	writeJSON(w, 200, map[string]any{"held_count": count, "tool_resume_errors": s.toolResumeErrors.Load()})
}

func streamTerminalChunk(chunk []byte) bool {
	for _, line := range bytes.Split(chunk, []byte("\n")) {
		data, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("data:"))
		if !ok {
			continue
		}
		data = bytes.TrimSpace(data)
		if bytes.Equal(data, []byte("[DONE]")) {
			return true
		}
		var event struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(data, &event) == nil && event.Type == "response.completed" {
			return true
		}
	}
	return false
}

// A failed stream never ends with [DONE]: clients must not read it as a
// complete answer. The edge treats the error event itself as terminal.
func emitOpenAIStreamError(w http.ResponseWriter, message string) {
	b, _ := json.Marshal(map[string]any{"error": map[string]string{"message": message, "type": "backend_stream_error"}})
	_, _ = w.Write(append(append([]byte("data: "), b...), []byte("\n\n")...))
	_ = http.NewResponseController(w).Flush()
}

type trustedSocketKey struct{}

func trustedCoreSocket(r *http.Request) bool {
	value, _ := r.Context().Value(trustedSocketKey{}).(bool)
	return value
}
