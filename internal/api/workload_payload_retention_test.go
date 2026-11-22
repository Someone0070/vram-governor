package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestWorkloadRetentionDaysDefaultAndDisabled(t *testing.T) {
	srv := &Server{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if days, enabled := srv.workloadRetentionDays(nil, 30, "payload"); !enabled || days != 30 {
		t.Fatalf("default payload retention=(%d,%v)", days, enabled)
	}
	zero := 0
	if days, enabled := srv.workloadRetentionDays(&zero, 14, "planner"); enabled || days != 0 {
		t.Fatalf("zero should disable retention, got (%d,%v)", days, enabled)
	}
	bad := -1
	if days, enabled := srv.workloadRetentionDays(&bad, 30, "payload"); enabled || days != 0 {
		t.Fatalf("invalid retention should disable, got (%d,%v)", days, enabled)
	}
	tooLarge := 36501
	if days, enabled := srv.workloadRetentionDays(&tooLarge, 30, "payload"); enabled || days != 0 {
		t.Fatalf("out-of-range retention should disable, got (%d,%v)", days, enabled)
	}
}

func TestMalformedRetentionScalarIsKeptAsDisabledPolicy(t *testing.T) {
	var config struct {
		Retention WorkloadRetentionConfig `yaml:"retention"`
	}
	if err := yaml.Unmarshal([]byte("retention:\n  payload_days: not-a-number\n  planner_decision_days: 0\n"), &config); err != nil {
		t.Fatalf("malformed retention setting stopped config decoding: %v", err)
	}
	if config.Retention.PayloadDays == nil || *config.Retention.PayloadDays >= 0 || config.Retention.PlannerDecisionDays == nil || *config.Retention.PlannerDecisionDays != 0 {
		t.Fatalf("unexpected parsed retention policy: %+v", config.Retention)
	}
}

func TestExpiredWorkloadPayloadIsReportedByAPI(t *testing.T) {
	srv, _, closeServer := testServer(t)
	defer closeServer()
	finished := time.Now().UTC().Add(-31 * 24 * time.Hour)
	row := &domain.Workload{Request: domain.WorkloadRequest{ID: "expired", OwnerID: "alice-owner", Payload: json.RawMessage(`{"model":"m"}`)}, Status: domain.WorkloadSucceeded, CreatedAt: finished, UpdatedAt: finished, FinishedAt: &finished, PayloadRetention: &domain.WorkloadPayloadRetention{PayloadStrippedAt: time.Now().UTC(), PayloadDays: 30, Message: "payload expired after 30 days"}}
	if _, _, err := srv.workloadStore.CreateWorkload(context.Background(), row); err != nil {
		t.Fatal(err)
	}
	get := request(t, srv.Handler(), http.MethodGet, "/api/v1/workloads/expired", "alice-token", nil)
	if get.Code != http.StatusOK || !strings.Contains(get.Body.String(), `"message":"payload expired after 30 days"`) {
		t.Fatalf("workload response does not explain expiry: status=%d body=%s", get.Code, get.Body.String())
	}
	artifacts := request(t, srv.Handler(), http.MethodGet, "/api/v1/workloads/expired/artifacts", "alice-token", nil)
	if artifacts.Code != http.StatusGone || !strings.Contains(artifacts.Body.String(), "payload expired after 30 days") {
		t.Fatalf("artifact response does not explain expiry: status=%d body=%s", artifacts.Code, artifacts.Body.String())
	}
}

// The maintenance loop must actually call the 7-day history pass: it once
// existed but was never wired in, so nothing was deleted (2026-11-22).
func TestWorkloadHistoryPassDeletesOldFinishedJobs(t *testing.T) {
	backing := store.NewMemoryStore()
	old := time.Now().UTC().Add(-8 * 24 * time.Hour)
	recent := time.Now().UTC().Add(-time.Hour)
	for id, finished := range map[string]time.Time{"old-job": old, "recent-job": recent} {
		f := finished
		if _, _, err := backing.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: id, CreatedAt: f}, Status: domain.WorkloadSucceeded, FinishedAt: &f, CreatedAt: f, UpdatedAt: f}); err != nil {
			t.Fatal(err)
		}
	}
	days := 7
	cfg := &Config{}
	cfg.Workloads.Retention.HistoryDays = &days
	srv := &Server{log: slog.New(slog.NewTextHandler(io.Discard, nil)), cfg: cfg, workloadStore: backing}
	srv.pruneWorkloadHistory(context.Background())
	if _, err := backing.GetWorkload(context.Background(), "old-job"); err == nil {
		t.Fatal("an 8-day-old finished job survived the history pass")
	}
	if _, err := backing.GetWorkload(context.Background(), "recent-job"); err != nil {
		t.Fatalf("a recent job was deleted: %v", err)
	}
}
