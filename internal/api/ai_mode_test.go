package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"vram-governor/internal/domain"
	"vram-governor/internal/wsproto"
)

func TestAIModeTelemetryRoundTripsToAdminOverview(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	ctx := context.Background()
	if _, err := srv.registerNode(ctx, wsproto.RegisterPayload{NodeID: "ai-node", NodeName: "AI node", LocationClass: "local", PowerControlMode: "dont_touch"}); err != nil {
		t.Fatal(err)
	}
	wireStatus := &wsproto.AIModeStatus{Supported: true, Enabled: true, Until: "2100-01-01T00:00:00Z"}
	srv.handleTelemetry(ctx, "ai-node", wsproto.TelemetryPayload{NodeID: "ai-node", AIMode: wireStatus})

	node, err := srv.nodes.GetNode(ctx, "ai-node")
	if err != nil {
		t.Fatal(err)
	}
	if node.Observed.AIMode == nil || *node.Observed.AIMode != (domain.AIModeStatus{Supported: true, Enabled: true, Until: "2100-01-01T00:00:00Z"}) {
		t.Fatalf("AI mode was not stored: %+v", node.Observed.AIMode)
	}
	node.Observed.AIMode.Until = "mutated clone"
	stored, err := srv.nodes.GetNode(ctx, "ai-node")
	if err != nil {
		t.Fatal(err)
	}
	if stored.Observed.AIMode == nil || stored.Observed.AIMode.Until != "2100-01-01T00:00:00Z" {
		t.Fatalf("memory store leaked the returned AI mode pointer: %+v", stored.Observed.AIMode)
	}

	req := httptest.NewRequest(http.MethodGet, "/admin/api/overview", nil)
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer admin-token")
	response := httptest.NewRecorder()
	srv.Handler().ServeHTTP(response, req)
	if response.Code != http.StatusOK {
		t.Fatalf("overview failed: %d %s", response.Code, response.Body.String())
	}
	var overview struct {
		Nodes []struct {
			ID       string `json:"id"`
			Observed struct {
				AIMode *domain.AIModeStatus `json:"ai_mode"`
			} `json:"observed"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &overview); err != nil {
		t.Fatal(err)
	}
	if len(overview.Nodes) != 1 || overview.Nodes[0].ID != "ai-node" || overview.Nodes[0].Observed.AIMode == nil || *overview.Nodes[0].Observed.AIMode != (domain.AIModeStatus{Supported: true, Enabled: true, Until: "2100-01-01T00:00:00Z"}) {
		t.Fatalf("overview lost AI mode: %+v", overview.Nodes)
	}
}
