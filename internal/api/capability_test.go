package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func capabilityTestLoad() capability.LoadObservation {
	at := time.Now().UTC()
	return capability.LoadObservation{NodeID: "n", TargetID: "n-router", Model: "m", Identity: capability.Identity{GGUF: capability.File{Path: "/models/m.gguf", Size: 123, MTimeNS: 456}}, Cards: []string{"n-gpu0"}, Config: capability.Config{Context: 2048, Slots: 2, Flags: map[string]string{"mtp": "false"}}, Buffers: map[string]capability.Buffers{"n-gpu0": {Model: 1000, KV: 2048, RS: 200}}, FreeMiB: map[string]float64{"n-gpu0": 10000}, StartedAt: at.Add(-time.Second), FinishedAt: at, Outcome: "loaded", Tier: "disk", WallSeconds: 1, Source: "runtime"}
}
func TestCapabilityShadowUsesOnlyPriorAndDeduplicates(t *testing.T) {
	s, _, cancel := testServer(t)
	defer cancel()
	o := capabilityTestLoad()
	ctx := context.Background()
	if err := s.recordCapability(ctx, "other", o); err == nil {
		t.Fatal("spoof accepted")
	}
	if err := s.recordCapability(ctx, "n", o); err != nil {
		t.Fatal(err)
	}
	backing, _ := s.capabilityStore()
	rows, err := backing.ListCapability(ctx, store.CapabilityQuery{Kind: "load"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Score.Scored || rows[0].Score.Prediction.Known {
		t.Fatalf("first load scored itself: %+v", rows)
	}
	if err := s.recordCapability(ctx, "n", o); err != nil {
		t.Fatal(err)
	}
	o.StartedAt = o.StartedAt.Add(time.Second)
	o.FinishedAt = o.FinishedAt.Add(time.Second)
	b := o.Buffers["n-gpu0"]
	b.Model += 500
	o.Buffers["n-gpu0"] = b
	if err := s.recordCapability(ctx, "n", o); err != nil {
		t.Fatal(err)
	}
	rows, _ = backing.ListCapability(ctx, store.CapabilityQuery{Kind: "load"})
	if len(rows) != 2 || !rows[1].Score.Scored || rows[1].Score.Devices["n-gpu0"].AbsoluteMiB != 500 {
		t.Fatalf("second prediction contaminated: %+v", rows)
	}
}
func TestCapabilityAdminEndpoints(t *testing.T) {
	s, _, cancel := testServer(t)
	defer cancel()
	ctx := context.Background()
	o := capabilityTestLoad()
	if err := s.recordCapability(ctx, "n", o); err != nil {
		t.Fatal(err)
	}
	if _, err := s.nodes.UpsertNode(ctx, &domain.Node{ID: "n", Accelerators: []domain.Accelerator{{ID: "n-gpu0", VRAMFreeMB: 10000}}}); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/admin/capability", "/v1/admin/capability/predict?model=m&targets=n-gpu0&context=4096&slots=2&mtp=false"} {
		for _, tc := range []struct {
			token  string
			status int
		}{{"", 401}, {"alice-token", 403}, {"admin-token", 200}} {
			got := capabilityAdminRequest(t, s, path, tc.token, nil)
			if got.Code != tc.status {
				t.Fatalf("%s %s got %d %s", path, tc.token, got.Code, got.Body.String())
			}
		}
	}
	got := capabilityAdminRequest(t, s, "/v1/admin/capability", "admin-token", nil)
	var views []capabilityView
	if err := json.Unmarshal(got.Body.Bytes(), &views); err != nil {
		t.Fatal(err)
	}
	if len(views) != 1 || views[0].ObservationCount != 1 || views[0].Fit.Devices["n-gpu0"].PerToken != 1 {
		t.Fatal(views)
	}
	got = capabilityAdminRequest(t, s, "/v1/admin/capability/predict?model=m&targets=n-gpu0&context=4096&slots=2&mtp=false", "admin-token", nil)
	var predictions []struct {
		Prediction capability.Prediction `json:"prediction"`
	}
	if err := json.Unmarshal(got.Body.Bytes(), &predictions); err != nil {
		t.Fatal(err)
	}
	if len(predictions) != 1 || !predictions[0].Prediction.Fits || predictions[0].Prediction.Devices["n-gpu0"].MiB != 5296 {
		t.Fatal(got.Body.String())
	}
	got = capabilityAdminRequest(t, s, "/v1/admin/capability/predict?model=m&targets=n-gpu0&context=bad&slots=2", "admin-token", nil)
	if got.Code != 400 {
		t.Fatal(got.Code)
	}
}

func capabilityAdminRequest(t *testing.T, s *Server, path, token string, _ any) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, path, nil)
	r.RemoteAddr = "127.0.0.1:12345"
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	return w
}
