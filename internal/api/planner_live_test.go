package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func TestPlannerRuntimeAdminPersistsAndFleetShowsIt(t *testing.T) {
	s, m, cancel := testServer(t)
	defer cancel()
	for _, tc := range []struct {
		token, body string
		code        int
	}{
		{"", `{"mode":"live"}`, 401}, {"alice-token", `{"mode":"live"}`, 403},
		{"admin-token", `{"mode":"bad"}`, 400}, {"admin-token", `{"mode":"live","live_models":[""]}`, 400},
		{"admin-token", `{"mode":"live"} {}`, 400}, {"admin-token", `{"mode":"live","live_models":["27B"],"objective":"latency"}`, 200},
	} {
		r := httptest.NewRequest(http.MethodPost, "/v1/admin/planner", strings.NewReader(tc.body))
		r.RemoteAddr = "127.0.0.1:1234"
		if tc.token != "" {
			r.Header.Set("Authorization", "Bearer "+tc.token)
		}
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != tc.code {
			t.Fatalf("body=%s code=%d: %s", tc.body, w.Code, w.Body.String())
		}
	}
	if m.PlannerRuntime().Mode != "live" || len(m.PlannerRuntime().LiveModels) != 1 {
		t.Fatal(m.PlannerRuntime())
	}
	backing := s.workloadStore.(store.PlannerExecutorStore)
	saved, err := backing.GetPlannerRuntime(context.Background())
	if err != nil || saved.Mode != "live" || saved.Objective != "latency" {
		t.Fatalf("%+v %v", saved, err)
	}
	restored := workloads.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), s.workloadStore, time.Second)
	defer restored.Close()
	if err = restored.ConfigurePlanner("off"); err != nil {
		t.Fatal(err)
	}
	if restored.PlannerRuntime().Mode != "live" || restored.PlannerRuntime().Objective != "latency" || restored.PlannerRuntime().LiveModels[0] != "27B" {
		t.Fatal(restored.PlannerRuntime())
	}
	for _, path := range []string{"/v1/admin/planner", "/v1/admin/fleet"} {
		w := capabilityAdminRequest(t, s, path, "admin-token", nil)
		if w.Code != 200 {
			t.Fatalf("%s %s", path, w.Body.String())
		}
		var result map[string]any
		if err = json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if path == "/v1/admin/fleet" {
			result = result["planner"].(map[string]any)
		}
		for _, key := range []string{"objective", "mode", "live_models", "current_plan", "in_flight_actions", "last_actions", "prediction_error"} {
			if _, ok := result[key]; !ok {
				t.Fatalf("missing %s in %s", key, w.Body.String())
			}
		}
	}
}
