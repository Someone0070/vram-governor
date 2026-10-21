package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/warmkeeper"
	"vram-governor/internal/wsproto"
)

func TestAdminRAMAndFleetExposeKeeperMeasurements(t *testing.T) {
	s, _, cancel := testServer(t)
	defer cancel()
	if _, err := s.nodes.UpsertNode(context.Background(), &domain.Node{ID: "ram-node"}); err != nil {
		t.Fatal(err)
	}
	status := warmkeeper.Status{Updated: time.Now().UTC(), BudgetBytes: 90 << 30, PinnedBytes: 20 << 30, BudgetParts: warmkeeper.BudgetParts{MemTotal: 125 << 30, ParkedKV: 5 << 30, ContainerBudget: 100 << 30, Host: warmkeeper.HostBudgetParts{Fresh: true, MemTotal: 125 << 30, MemAvailable: 60 << 30, ARCSize: 16 << 30, ARCMin: 4 << 30, ARCReclaimable: 12 << 30, SafetyFloor: 8 << 30, Budget: 90 << 30}}, Models: []warmkeeper.ModelStatus{{ID: "gemma", Bytes: 20 << 30, Pinned: true, Value: 3300}}, Events: []string{"pinned gemma: ranked demand"}}
	raw, _ := json.Marshal(status)
	s.handleTelemetry(context.Background(), "ram-node", wsproto.TelemetryPayload{RAM: raw})
	hint := wsproto.WarmHintPayload{At: time.Now().UTC(), Ranked: []planner.RAMPin{{Model: "gemma", Value: 3300}}}
	s.telemetryMu.Lock()
	s.ramHints = map[string]wsproto.WarmHintPayload{"ram-node": hint}
	s.telemetryMu.Unlock()
	for _, path := range []string{"/v1/admin/ram", "/v1/admin/fleet"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("Authorization", "Bearer admin-token")
		response := httptest.NewRecorder()
		s.Handler().ServeHTTP(response, req)
		if response.Code != 200 {
			t.Fatalf("%s: %d %s", path, response.Code, response.Body.String())
		}
		var result struct {
			Nodes []nodeRAM `json:"nodes"`
			RAM   []nodeRAM `json:"ram"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		rows := result.Nodes
		if path == "/v1/admin/fleet" {
			rows = result.RAM
		}
		if len(rows) != 1 || rows[0].Stale || rows[0].Status == nil || rows[0].Status.BudgetBytes != 90<<30 || rows[0].Status.BudgetParts.ParkedKV != 5<<30 || rows[0].Status.BudgetParts.Host != status.BudgetParts.Host || rows[0].Status.BudgetParts.ContainerBudget != 100<<30 || rows[0].Status.Models[0].Value != 3300 || len(rows[0].Status.Events) != 1 || rows[0].Hint.Ranked[0].Model != "gemma" {
			t.Fatalf("%s: %+v body=%s", path, rows, response.Body.String())
		}
	}
}
