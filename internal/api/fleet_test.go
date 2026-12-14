package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func TestFleetAndTraceRequireAdmin(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	for _, path := range []string{"/v1/admin/trace", "/v1/admin/fleet?window=1h", "/v1/admin/ram"} {
		for _, tc := range []struct {
			token string
			want  int
		}{{"", http.StatusUnauthorized}, {"alice-token", http.StatusForbidden}, {"admin-token", http.StatusOK}} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.RemoteAddr = "127.0.0.1:1234"
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			response := httptest.NewRecorder()
			srv.Handler().ServeHTTP(response, req)
			if response.Code != tc.want {
				t.Fatalf("%s token=%q got %d want %d: %s", path, tc.token, response.Code, tc.want, response.Body.String())
			}
		}
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.RemoteAddr = "203.0.113.1:1234"
		req.Header.Set("Authorization", "Bearer admin-token")
		response := httptest.NewRecorder()
		srv.Handler().ServeHTTP(response, req)
		if response.Code != http.StatusForbidden {
			t.Fatalf("admin network bypass: %d", response.Code)
		}
	}
}
func TestFleetTraceValidationAndExport(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	end := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	_, _, err := srv.workloadStore.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: "terminal", Payload: json.RawMessage(`{"prompt":"SENSITIVE_SENTINEL"}`)}, Status: domain.WorkloadRejected, CreatedAt: end.Add(-time.Minute), FinishedAt: &end})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/v1/admin/trace?since=bad", 400}, {"/v1/admin/trace?until=bad", 400},
		{"/v1/admin/trace?since=2026-10-02T00:00:00Z&until=2026-10-01T00:00:00Z", 400},
		{"/v1/admin/fleet?window=7h", 400}, {"/v1/admin/fleet?window=6h", 200}, {"/v1/admin/fleet?window=24h", 200},
		{"/v1/admin/trace?since=2026-10-01T00:00:00Z&until=2026-10-02T00:00:00Z", 200},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("Authorization", "Bearer admin-token")
		response := httptest.NewRecorder()
		srv.Handler().ServeHTTP(response, req)
		if response.Code != tc.want {
			t.Fatalf("%s: %d %s", tc.path, response.Code, response.Body.String())
		}
		if strings.Contains(response.Body.String(), "SENSITIVE_SENTINEL") {
			t.Fatal("endpoint leaked prompt")
		}
		if strings.HasPrefix(tc.path, "/v1/admin/trace?since=2026-10-01") {
			if response.Header().Get("Content-Type") != "application/x-ndjson" || response.Result().Trailer.Get("X-Trace-Complete") != "true" || !strings.Contains(response.Body.String(), `"id":"terminal"`) {
				t.Fatalf("bad streamed response: %v %s", response.Result(), response.Body.String())
			}
		}
	}
}
