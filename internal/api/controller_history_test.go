package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type durationHistorySpy struct {
	store.WorkloadStore
	calls, rows int
}

func (s *durationHistorySpy) ListNodeCommandRecovery(context.Context, string, string) ([]*domain.NodeCommand, error) {
	return nil, fmt.Errorf("duration estimator must not read recovery history")
}
func (s *durationHistorySpy) ListNodeCommandDurationSamples(ctx context.Context, node, command string) ([]*domain.NodeCommand, error) {
	rows, err := s.WorkloadStore.ListNodeCommandDurationSamples(ctx, node, command)
	s.calls++
	s.rows += len(rows)
	return rows, err
}
func TestCommandDurationUsesBoundedRecentEvidence(t *testing.T) {
	backing := store.NewMemoryStore()
	now := time.Now().UTC()
	for i := 0; i < 5000; i++ {
		end := now.Add(time.Duration(i) * time.Second)
		start := end.Add(-time.Second)
		if i < 5000-store.DurationEvidenceSamples {
			start = end.Add(-time.Hour)
		}
		id := fmt.Sprint(i)
		if _, _, err := backing.CreateNodeCommand(context.Background(), &domain.NodeCommand{ID: id, IdempotencyKey: id, NodeID: "node", Command: "load_model", Status: domain.NodeCommandSucceeded, CreatedAt: start, SentAt: &start, CompletedAt: &end}); err != nil {
			t.Fatal(err)
		}
	}
	spy := &durationHistorySpy{WorkloadStore: backing}
	s := &Server{workloadStore: spy}
	if got := s.measuredNodeCommandDuration(context.Background(), &domain.NodeCommand{NodeID: "node", Command: "load_model"}); got != time.Second {
		t.Fatalf("stale lifetime maximum changed wait: %s", got)
	}
	if spy.calls != 1 || spy.rows != store.DurationEvidenceSamples {
		t.Fatalf("estimator read %d calls/%d bodies", spy.calls, spy.rows)
	}
}

func TestControllerHistoryAdminCountsAndAuthorization(t *testing.T) {
	s, _, cancel := testServer(t)
	defer cancel()
	s.pruneControllerHistory(context.Background())
	for _, tc := range []struct {
		token string
		want  int
	}{{"", http.StatusUnauthorized}, {"alice-token", http.StatusForbidden}, {"admin-token", http.StatusOK}} {
		req := httptest.NewRequest(http.MethodGet, "/admin/api/controller-history", nil)
		req.RemoteAddr = "127.0.0.1:1234"
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		response := httptest.NewRecorder()
		s.Handler().ServeHTTP(response, req)
		if response.Code != tc.want {
			t.Fatalf("token %q status=%d body=%s", tc.token, response.Code, response.Body.String())
		}
		if tc.want == http.StatusOK {
			var body struct {
				LastPass *time.Time                      `json:"last_pass"`
				Deleted  store.ControllerRetentionResult `json:"deleted"`
				Samples  int                             `json:"duration_samples"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.LastPass == nil || body.Samples != store.DurationEvidenceSamples {
				t.Fatalf("missing retention status: %s", response.Body.String())
			}
		}
	}
}

type failingHistoryStore struct {
	store.WorkloadStore
	fail  bool
	calls int
}

func (s *failingHistoryStore) PruneControllerHistory(ctx context.Context, now time.Time, batch int) (store.ControllerRetentionResult, error) {
	s.calls++
	if s.fail {
		return store.ControllerRetentionResult{}, fmt.Errorf("query failed: missing retention column")
	}
	return store.ControllerRetentionResult{NodeCommands: 1}, nil
}
func TestControllerHistoryQueryFailureLogsAndSkips(t *testing.T) {
	var logs bytes.Buffer
	backing := &failingHistoryStore{WorkloadStore: store.NewMemoryStore(), fail: true}
	s := &Server{workloadStore: backing, log: slog.New(slog.NewTextHandler(&logs, nil))}
	s.pruneControllerHistory(context.Background())
	if s.controllerHistory.Error == "" || s.controllerHistory.Total.NodeCommands != 0 || !strings.Contains(logs.String(), "controller history retention skipped") || !strings.Contains(logs.String(), "query failed") {
		t.Fatalf("failure was not safely logged/skipped: status=%+v logs=%s", s.controllerHistory.Deleted, logs.String())
	}
	backing.fail = false
	s.pruneControllerHistory(context.Background())
	if backing.calls != 2 || s.controllerHistory.Error != "" || s.controllerHistory.Total.NodeCommands != 1 {
		t.Fatal("controller did not resume after query failure")
	}
}
