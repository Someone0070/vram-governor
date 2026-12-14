package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

type clientAPITestStore struct {
	*store.MemoryStore
	activeListings int
}

func (s *clientAPITestStore) ListControllerWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	s.activeListings++
	return s.MemoryStore.ListControllerWorkloads(ctx)
}

func newClientAPITestServer(t *testing.T) (*Server, *workloads.Manager, *clientAPITestStore) {
	t.Helper()
	backing := &clientAPITestStore{MemoryStore: store.NewMemoryStore()}
	cfg := &Config{}
	cfg.Auth.AdminPrivateCIDRs = []string{"127.0.0.0/8"}
	cfg.Auth.Credentials = []CredentialConfig{{ID: "admin", Token: "test-admin-token", OwnerID: "ops", Plane: "admin", Scopes: []string{"*"}}}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager := workloads.NewManager(log, backing, time.Second)
	srv := NewServer(cfg, log, backing, nil, nil)
	srv.workloads = manager
	t.Cleanup(srv.Close)
	t.Cleanup(manager.Close)
	return srv, manager, backing
}

func requestClientAPI(srv *Server, method, path, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer test-admin-token")
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func TestAdminClientsListsActiveCountsAndRecentHistory(t *testing.T) {
	srv, manager, backing := newClientAPITestServer(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	emptySrv, _, _ := newClientAPITestServer(t)
	emptyResponse := requestClientAPI(emptySrv, http.MethodGet, "/admin/api/clients", "", "")
	if emptyResponse.Code != http.StatusOK || strings.TrimSpace(emptyResponse.Body.String()) != `{"clients":[]}` {
		t.Fatalf("empty clients response: %d %s", emptyResponse.Code, emptyResponse.Body.String())
	}
	manager.SetPausedPrincipals([]string{"pinned"})
	if err := manager.PutClientPause(ctx, store.ClientPause{PrincipalID: "store-only", SetBy: "admin", SetAt: now, Reason: "other work"}, "", ""); err != nil {
		t.Fatal(err)
	}
	add := func(id, principal, owner, adapter, payload string, status domain.WorkloadStatus, created time.Time, finished *time.Time) {
		t.Helper()
		row := &domain.Workload{Request: domain.WorkloadRequest{
			ID: "client-api-" + id, PrincipalID: principal, OwnerID: owner, Adapter: adapter, Payload: []byte(payload),
		}, Status: status, CreatedAt: created, FinishedAt: finished}
		if _, created, err := backing.CreateWorkload(ctx, row); err != nil || !created {
			t.Fatalf("create %s: created=%v err=%v", id, created, err)
		}
	}
	oldest := now.Add(-3 * time.Hour)
	lastSeen := now.Add(-10 * time.Minute)
	recentFinish, oldFinish := now.Add(-time.Minute), now.Add(-25*time.Hour)
	add("q", "active", "old-owner", "llamacpp", `{"model":"vision"}`, domain.WorkloadQueued, oldest, nil)
	add("w", "active", "old-owner", "speech", `{}`, domain.WorkloadWaiting, now.Add(-2*time.Hour), nil)
	add("r", "active", "old-owner", "llamacpp", `{"model":"vision"}`, domain.WorkloadRunning, now.Add(-time.Hour), nil)
	newestActive := now.Add(-time.Hour)
	add("f", "active", "current-owner", "llamacpp", `{"model":"historical"}`, domain.WorkloadSucceeded, lastSeen, &recentFinish)
	recentCreated := now.Add(-26 * time.Hour)
	add("recent", "recent", "recent-owner", "llamacpp", `{}`, domain.WorkloadFailed, recentCreated, &recentFinish)
	add("old", "old", "old-owner", "llamacpp", `{}`, domain.WorkloadSucceeded, now.Add(-27*time.Hour), &oldFinish)

	rec := requestClientAPI(srv, http.MethodGet, "/admin/api/clients", "", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET returned %d: %s", rec.Code, rec.Body.String())
	}
	if backing.activeListings != 1 {
		t.Fatalf("GET listed active workloads %d times", backing.activeListings)
	}
	// a refresh within 20 s reuses the last snapshot: no database read
	if again := requestClientAPI(srv, http.MethodGet, "/admin/api/clients", "", ""); again.Code != http.StatusOK || backing.activeListings != 1 {
		t.Fatalf("second GET: %d, listings %d", again.Code, backing.activeListings)
	}
	var body struct {
		Clients []workloads.Client `json:"clients"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	empty := []workloads.ClientModelCount{}
	want := []workloads.Client{
		// last seen is the newest job the controller saw active; clients with
		// only finished jobs (from before it saw them) are not listed
		{PrincipalID: "active", OwnerID: "old-owner", Queued: 2, Running: 1, ByModel: []workloads.ClientModelCount{
			{Model: "speech", Queued: 1}, {Model: "vision", Queued: 1, Running: 1},
		}, OldestQueuedAt: &oldest, LastSeenAt: &newestActive},
		{PrincipalID: "pinned", Paused: true, PinnedByConfig: true, ByModel: empty},
		{PrincipalID: "store-only", Paused: true, PausedBy: "admin", PausedReason: "other work", ByModel: empty},
	}
	if !reflect.DeepEqual(body.Clients, want) {
		t.Fatalf("unexpected clients: %s", rec.Body.String())
	}
}

func TestAdminClientPauseChanges(t *testing.T) {
	srv, manager, backing := newClientAPITestServer(t)
	manager.SetPausedPrincipals([]string{"pinned"})
	const path = "/admin/api/clients/client/pause"
	now := time.Now().UTC()
	until := now.Add(time.Hour).Truncate(time.Second)
	past := now.Add(-time.Hour).Format(time.RFC3339)
	for _, tc := range []struct {
		key, body  string
		code       int
		wantUntil  time.Time
		maxDrift   time.Duration
		wantReason string
	}{
		{key: "minutes", body: `{"minutes":15,"reason":"backlog"}`, code: 200, wantUntil: now.Add(15 * time.Minute), maxDrift: 5 * time.Second, wantReason: "backlog"},
		{key: "until", body: `{"until":"` + until.Format(time.RFC3339) + `"}`, code: 200, wantUntil: until},
		{key: "indefinite", body: `{"until":null,"minutes":null}`, code: 200},
		{key: "cap", body: `{"minutes":99999}`, code: 200, wantUntil: now.Add(30 * 24 * time.Hour), maxDrift: 5 * time.Second},
		{key: "past", body: `{"until":"` + past + `"}`, code: 400},
		{key: "both", body: `{"until":"` + until.Format(time.RFC3339) + `","minutes":1}`, code: 400},
		{key: "zero", body: `{"minutes":0}`, code: 400},
		{body: `{}`, code: 400},
		{key: "cap", body: `{"minutes":5}`, code: 409},
	} {
		rec := requestClientAPI(srv, http.MethodPut, path, tc.key, tc.body)
		if rec.Code != tc.code {
			t.Fatalf("PUT %s key=%q returned %d, want %d: %s", tc.body, tc.key, rec.Code, tc.code, rec.Body.String())
		}
		if tc.code != http.StatusOK {
			continue
		}
		var entry workloads.Client
		if err := json.Unmarshal(rec.Body.Bytes(), &entry); err != nil {
			t.Fatal(err)
		}
		if entry.PrincipalID != "client" || !entry.Paused || entry.PausedBy != "admin" || entry.PausedReason != tc.wantReason {
			t.Fatalf("unexpected PUT response: %s", rec.Body.String())
		}
		if tc.wantUntil.IsZero() {
			if entry.PausedUntil != nil {
				t.Fatalf("indefinite pause had deadline %v", entry.PausedUntil)
			}
		} else if entry.PausedUntil == nil || entry.PausedUntil.Sub(tc.wantUntil).Abs() > tc.maxDrift {
			t.Fatalf("deadline=%v, want %v", entry.PausedUntil, tc.wantUntil)
		}
	}
	deny := requestClientAPI(srv, http.MethodDelete, "/admin/api/clients/pinned/pause", "", "")
	if deny.Code != http.StatusConflict || !strings.Contains(deny.Body.String(), "pinned in controller.yaml") {
		t.Fatalf("DELETE pinned returned %d: %s", deny.Code, deny.Body.String())
	}
	resume := requestClientAPI(srv, http.MethodDelete, path, "", "")
	if resume.Code != http.StatusNoContent || resume.Body.Len() != 0 {
		t.Fatalf("DELETE returned %d: %s", resume.Code, resume.Body.String())
	}
	replay := requestClientAPI(srv, http.MethodPut, path, "minutes", `{"minutes":15,"reason":"backlog"}`)
	if replay.Code != http.StatusOK || !strings.Contains(replay.Body.String(), `"paused":false`) {
		t.Fatalf("PUT replay returned %d: %s", replay.Code, replay.Body.String())
	}
	events, err := backing.ListAuditEvents(context.Background(), "", 20)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, e := range events {
		if e.ActorID == "admin" {
			counts[e.Type]++
		}
	}
	if counts["client.paused"] != 4 || counts["client.resumed"] != 1 {
		t.Fatalf("audit counts %+v", counts)
	}
}
