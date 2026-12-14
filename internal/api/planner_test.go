package api

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
	"vram-governor/internal/store"
)

func TestPlannerAdminEndpoints(t *testing.T) {
	s, _, cancel := testServer(t)
	defer cancel()
	backing := store.NewMemoryStore()
	s.workloadStore = backing
	at := time.Now().UTC()
	d := store.PlannerDecision{ID: "decision", At: at, KeepMakespan: 141, PredictedMakespan: 96, Reasons: []string{"move 27B"}, JobIDs: []string{"j"}}
	if err := backing.SavePlannerDecision(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/v1/admin/planner", "/v1/admin/planner/decisions"} {
		for _, tc := range []struct {
			token string
			code  int
		}{{"", 401}, {"alice-token", 403}, {"admin-token", 200}} {
			got := capabilityAdminRequest(t, s, path, tc.token, nil)
			if got.Code != tc.code {
				t.Fatalf("%s %s: %d %s", path, tc.token, got.Code, got.Body.String())
			}
		}
	}
	got := capabilityAdminRequest(t, s, "/v1/admin/planner", "admin-token", nil)
	var view struct {
		Gain    float64  `json:"predicted_gain_seconds"`
		Reasons []string `json:"reasons"`
	}
	if err := json.Unmarshal(got.Body.Bytes(), &view); err != nil || view.Gain != 45 || len(view.Reasons) != 1 {
		t.Fatalf("%s %v", got.Body.String(), err)
	}
	got = capabilityAdminRequest(t, s, "/v1/admin/planner/decisions?since=bad", "admin-token", nil)
	if got.Code != 400 {
		t.Fatal(got.Code)
	}
	got = capabilityAdminRequest(t, s, "/v1/admin/planner/decisions?since="+at.Add(time.Second).Format(time.RFC3339Nano), "admin-token", nil)
	if got.Body.String() != "[]\n" {
		t.Fatal(got.Body.String())
	}
}

func TestPlannerConfigModes(t *testing.T) {
	for _, mode := range []string{"", "off", "shadow", "live", "execute"} {
		path := filepath.Join(t.TempDir(), "controller.yaml")
		data := "listen_addr: ':8080'\n"
		if mode != "" {
			data += "workloads:\n  planner:\n    mode: " + mode + "\n"
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := LoadConfig(path)
		if mode == "execute" {
			if err == nil {
				t.Fatal("accepted executable planner mode")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		want := mode
		if want == "" {
			want = "shadow"
		}
		if cfg.Workloads.Planner.Mode != want {
			t.Fatalf("mode=%q got %q", mode, cfg.Workloads.Planner.Mode)
		}
	}
}
