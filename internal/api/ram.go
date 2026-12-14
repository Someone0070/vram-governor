package api

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"vram-governor/internal/warmkeeper"
	"vram-governor/internal/wsproto"
)

type nodeRAM struct {
	NodeID string                  `json:"node_id"`
	Status *warmkeeper.Status      `json:"status"`
	Hint   wsproto.WarmHintPayload `json:"ranked_hint"`
	Stale  bool                    `json:"stale"`
}

func (s *Server) ramSnapshot(ctx context.Context) ([]nodeRAM, error) {
	nodes, err := s.nodes.ListNodes(ctx)
	if err != nil {
		return nil, err
	}
	out := []nodeRAM{}
	s.telemetryMu.RLock()
	defer s.telemetryMu.RUnlock()
	for _, node := range nodes {
		item := nodeRAM{NodeID: node.ID, Hint: s.ramHints[node.ID], Stale: true}
		var status warmkeeper.Status
		if json.Unmarshal(s.ramReports[node.ID], &status) == nil {
			item.Status = &status
			item.Stale = status.Updated.IsZero() || time.Since(status.Updated) > 5*time.Minute
		}
		out = append(out, item)
	}
	return out, nil
}
func (s *Server) handleAdminRAM(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	result, err := s.ramSnapshot(r.Context())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "RAM inventory unavailable"})
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"nodes": result})
}

// The keeper inventories resolved file sizes even before the first model load.
// Use these measurements for size-based estimates when timings are missing.
func (s *Server) ramModelSizes() map[string]map[string]int64 {
	out := map[string]map[string]int64{}
	s.telemetryMu.RLock()
	defer s.telemetryMu.RUnlock()
	for node, raw := range s.ramReports {
		var status warmkeeper.Status
		if json.Unmarshal(raw, &status) != nil || time.Since(status.Updated) > 5*time.Minute {
			continue
		}
		out[node] = map[string]int64{}
		for _, model := range status.Models {
			if model.Bytes > 0 {
				out[node][model.ID] = model.Bytes
			}
		}
	}
	return out
}
