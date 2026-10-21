package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestPlannerObjectiveOnlyUpdatePersists(t *testing.T) {
	s, m, cancel := testServer(t)
	defer cancel()
	for _, objective := range []string{"latency", "throughput"} {
		req := httptest.NewRequest(http.MethodPost, "/v1/admin/planner", strings.NewReader(fmt.Sprintf(`{"objective":%q}`, objective)))
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("Authorization", "Bearer admin-token")
		response := httptest.NewRecorder()
		s.Handler().ServeHTTP(response, req)
		if response.Code != 200 {
			t.Fatal(response.Code, response.Body.String())
		}
		var body struct{ Objective string }
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || body.Objective != objective {
			t.Fatal(body, err)
		}
		saved, err := s.workloadStore.(store.PlannerExecutorStore).GetPlannerRuntime(context.Background())
		if err != nil || saved.Objective != planner.Objective(objective) || m.PlannerRuntime().Objective != saved.Objective {
			t.Fatal(saved, err)
		}
	}
}

func TestPlannerObjectiveConfiguration(t *testing.T) {
	for _, objective := range []string{"throughput", "latency", "unknown"} {
		path := filepath.Join(t.TempDir(), "controller.yaml")
		if err := os.WriteFile(path, []byte(fmt.Sprintf(`listen_addr: ":8080"
workloads:
  planner:
    objective: %s
`, objective)), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(path)
		if objective == "unknown" {
			if err == nil {
				t.Fatal("invalid objective accepted")
			}
			continue
		}
		if err != nil || cfg.Workloads.Planner.Objective != planner.Objective(objective) {
			t.Fatal(cfg, err)
		}
	}
}

func TestPlannerCombinedDiskObjectiveUpdate(t *testing.T) {
	s, m, cancel := testServer(t)
	defer cancel()
	post := func(body string) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/admin/planner", strings.NewReader(body))
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("Authorization", "Bearer admin-token")
		response := httptest.NewRecorder()
		s.Handler().ServeHTTP(response, req)
		return response.Code
	}
	if code := post(`{"disk_mode":"live","objective":"latency"}`); code != 200 {
		t.Fatal(code)
	}
	v := m.PlannerRuntime()
	if v.DiskMode != "live" || v.Objective != planner.Latency {
		t.Fatal(v)
	}
	if code := post(`{"disk_mode":"off","objective":"invalid"}`); code != 400 {
		t.Fatal(code)
	}
	if got := m.PlannerRuntime(); got.DiskMode != v.DiskMode || got.Objective != v.Objective {
		t.Fatal("partial settings update", got)
	}
	if code := post(`{"disk_mode":"shadow"}`); code != 200 {
		t.Fatal(code)
	}
	saved, err := s.workloadStore.(store.PlannerExecutorStore).GetPlannerRuntime(context.Background())
	if err != nil || saved.DiskMode != "shadow" || saved.Objective != planner.Latency {
		t.Fatal(saved, err)
	}
}
