package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"

	"vram-governor/internal/domain"
)

func TestPhase4aProductionTrustOnlyPrivateSocket(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	srv.cfg.Production = true
	seen := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !trustedCoreSocket(r) || r.RemoteAddr != "192.0.2.5:12345" {
			t.Errorf("socket trust or client address lost: %s", r.RemoteAddr)
		}
		io.WriteString(w, r.Header.Get("X-VRAM-Edge-Request"))
	})
	req := httptest.NewRequest("GET", "http://example.test/", nil)
	req.Header.Set("X-VRAM-Edge-Remote", "192.0.2.5:12345")
	req.Header.Set("X-VRAM-Edge-Request", "private-edge")
	private := httptest.NewRecorder()
	srv.edgeBoundary(srv.securityMiddleware(seen), true).ServeHTTP(private, req)
	if private.Code != 200 || private.Body.String() != "private-edge" {
		t.Fatalf("private socket blocked: %d %s", private.Code, private.Body.String())
	}
	public := httptest.NewRecorder()
	srv.edgeBoundary(srv.securityMiddleware(seen), false).ServeHTTP(public, req.Clone(req.Context()))
	if public.Code != http.StatusUpgradeRequired {
		t.Fatalf("TCP bypassed TLS: %d", public.Code)
	}
}

func TestPhase4aPublicJSONCannotForgeReplayMetadata(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	req := httptest.NewRequest("POST", "/v1/workloads", strings.NewReader("{}"))
	p := Principal{ID: "test", OwnerID: "owner", Adapters: map[string]struct{}{"mock": {}}}
	w := domain.WorkloadRequest{Adapter: "mock", EdgeRequestID: "forged", EdgeRequestIDs: []string{"forged-alias"}, RequestFingerprint: "forged-hash"}
	if err := srv.prepareRequest(req, p, &w); err != nil {
		t.Fatal(err)
	}
	if w.EdgeRequestID != "" || len(w.EdgeRequestIDs) > 0 || w.RequestFingerprint != "" {
		t.Fatalf("forged metadata retained: %+v", w)
	}
}

func TestPhase4aDrainingPrivateRequestsAreRetryable(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	srv.BeginDrain()
	result := httptest.NewRecorder()
	srv.SocketHandler().ServeHTTP(result, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader("{}")))
	if result.Code != 503 || result.Header().Get("X-VRAM-Core-Draining") == "" {
		t.Fatalf("drain response=%d %v", result.Code, result.Header())
	}
}

func TestPhase4aGovernorCancelRemainsExplicit(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	manager := workloads.NewManager(srv.log, store.NewMemoryStore(), time.Second)
	manager.RegisterAdapter(workloads.NewMockAdapter())
	defer manager.Close()
	srv.SetWorkloadManager(manager)
	row, _, err := manager.Submit(context.Background(), domain.WorkloadRequest{ID: "explicit-cancel", PrincipalID: "alice", OwnerID: "alice-owner", Plane: domain.PlaneOpenAI, Adapter: "mock", WorkloadType: "llm.chat", QueuePolicy: domain.QueueWait, Payload: json.RawMessage(`{}`), RequestFingerprint: "test-body"})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"governor":{"cancel":"explicit-cancel"}}`))
	req.Header.Set("Authorization", "Bearer alice-token")
	result := httptest.NewRecorder()
	srv.Handler().ServeHTTP(result, req)
	if result.Code != 200 {
		t.Fatalf("cancel=%d %s", result.Code, result.Body.String())
	}
	row, err = manager.Get(context.Background(), row.Request.ID)
	if err != nil || row.Status != domain.WorkloadCancelled {
		t.Fatalf("explicit cancel row=%+v err=%v", row, err)
	}
}

func TestPhase4aAdminHeldCount(t *testing.T) {
	srv, manager, stop := testServer(t)
	defer stop()
	req := domain.WorkloadRequest{ID: "admin-held", PrincipalID: "alice", OwnerID: "alice-owner", Plane: domain.PlaneOpenAI, RequestFingerprint: "test-body"}
	_, _, err := srv.nodes.(*store.MemoryStore).CreateWorkload(context.Background(), &domain.Workload{Request: req, Status: domain.WorkloadSucceeded, InlineOutput: json.RawMessage(`{"answer":"held"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if err = manager.HoldInference(context.Background(), req.ID); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest("GET", "/api/admin/inference/held", nil)
	request.RemoteAddr = "127.0.0.1:12345"
	request.Header.Set("Authorization", "Bearer admin-token")
	result := httptest.NewRecorder()
	srv.Handler().ServeHTTP(result, request)
	if result.Code != 200 || !strings.Contains(result.Body.String(), `"held_count":1`) {
		t.Fatalf("admin count=%d %s", result.Code, result.Body.String())
	}
}
