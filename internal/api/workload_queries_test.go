package api

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

type queryBodyCounter struct {
	store.WorkloadStore
	gets, lists, summaryBytes int
	filters                   []store.WorkloadSummaryFilter
}

func (c *queryBodyCounter) GetWorkload(ctx context.Context, id string) (*domain.Workload, error) {
	c.gets++
	return c.WorkloadStore.GetWorkload(ctx, id)
}
func (c *queryBodyCounter) ListWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	c.lists++
	return c.WorkloadStore.ListWorkloads(ctx)
}
func (c *queryBodyCounter) QueryWorkloadSummaries(ctx context.Context, f store.WorkloadSummaryFilter) ([]*domain.Workload, error) {
	c.filters = append(c.filters, f)
	rows, err := c.WorkloadStore.QueryWorkloadSummaries(ctx, f)
	b, _ := json.Marshal(rows)
	c.summaryBytes += len(b)
	return rows, err
}
func queryFixture(t *testing.T) (*Server, *queryBodyCounter) {
	t.Helper()
	srv, old, cleanup := testServer(t)
	t.Cleanup(cleanup)
	old.Close()
	c := &queryBodyCounter{WorkloadStore: srv.workloadStore}
	srv.workloadStore = c
	m := workloads.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), c, time.Second)
	srv.workloads = m
	t.Cleanup(m.Close)
	stamp := time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 5000; i++ {
		owner := "alice-owner"
		if i%2 == 0 {
			owner = "bob-owner"
		}
		_, _, err := c.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("history-%04d", i), OwnerID: owner, Plane: domain.PlaneAPI, Adapter: "mock", Payload: json.RawMessage("{\"prompt\":\"" + strings.Repeat("x", 2048) + "\"}")}, Status: domain.WorkloadSucceeded, CreatedAt: stamp.Add(time.Duration(i/10) * time.Second), InlineOutput: json.RawMessage("{\"output\":\"secret\"}"), StreamOutput: []byte("stream-secret"), Plan: &domain.ExecutionPlan{Material: json.RawMessage("{\"secret\":true}")}, Execution: &domain.ExecutionHandle{Opaque: json.RawMessage("{\"secret\":true}")}})
		if err != nil {
			t.Fatal(err)
		}
	}
	return srv, c
}
func TestWorkloadHistorySummariesFullAndCursor5000(t *testing.T) {
	srv, c := queryFixture(t)
	defaultPage := comfyHistoryRequest(t, srv, "alice-token", "/api/v1/workloads")
	var defaultRows []*domain.Workload
	if err := json.Unmarshal(defaultPage.Body.Bytes(), &defaultRows); err != nil || len(defaultRows) != 500 {
		t.Fatalf("default page: rows=%d err=%v", len(defaultRows), err)
	}
	response := comfyHistoryRequest(t, srv, "alice-token", "/api/v1/workloads?limit=137")
	if response.Code != 200 {
		t.Fatal(response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), "secret") || strings.Contains(response.Body.String(), "prompt") || strings.Contains(response.Body.String(), "stream_output") {
		t.Fatal("summary leaked bodies")
	}
	if c.gets != 0 || c.lists != 0 {
		t.Fatalf("default decoded full bodies: gets=%d lists=%d", c.gets, c.lists)
	}
	full := comfyHistoryRequest(t, srv, "alice-token", "/api/v1/workloads?limit=3&full=1")
	if full.Code != 200 || !strings.Contains(full.Body.String(), "prompt") || !strings.Contains(full.Body.String(), "secret") || c.gets != 3 {
		t.Fatalf("full hydration: status=%d gets=%d", full.Code, c.gets)
	}
	seen := map[string]bool{}
	pages := 0
	for {
		var rows []*domain.Workload
		if err := json.Unmarshal(response.Body.Bytes(), &rows); err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			if row.Request.OwnerID != "alice-owner" || seen[row.Request.ID] {
				t.Fatalf("foreign or duplicate: %s", row.Request.ID)
			}
			seen[row.Request.ID] = true
		}
		if len(rows) == 0 {
			break
		}
		pages++
		if pages > 25 {
			t.Fatal("pagination did not terminate")
		}
		cursor := response.Header().Get("X-Next-Before")
		if cursor == "" {
			t.Fatal("missing next cursor")
		}
		response = comfyHistoryRequest(t, srv, "alice-token", "/api/v1/workloads?limit=137&before="+url.QueryEscape(cursor))
		if response.Code != 200 {
			t.Fatal(response.Code, response.Body.String())
		}
	}
	if len(seen) != 2500 {
		t.Fatalf("history omitted rows: %d", len(seen))
	}
	if c.gets != 3 || c.lists != 0 {
		t.Fatalf("paging decoded bodies: gets=%d lists=%d", c.gets, c.lists)
	}
	for _, bad := range []string{"bad", "2026-10-21T00:00:00Z,", ",id"} {
		if r := comfyHistoryRequest(t, srv, "alice-token", "/api/v1/workloads?before="+url.QueryEscape(bad)); r.Code != 400 {
			t.Fatalf("bad cursor accepted: %q", bad)
		}
	}
}
func TestRemainingAPICallersBoundBodiesWith5000History(t *testing.T) {
	srv, c := queryFixture(t)
	addComfyReadCredential(srv)
	create := func(w *domain.Workload) {
		t.Helper()
		if _, _, err := c.CreateWorkload(context.Background(), w); err != nil {
			t.Fatal(err)
		}
	}
	create(&domain.Workload{Request: domain.WorkloadRequest{ID: "queue", OwnerID: "owner", Adapter: "comfy", Plane: domain.PlaneComfy, PinnedTargetID: "ui-target", ItemID: "queue", Payload: json.RawMessage("{\"prompt\":{\"1\":{\"class_type\":\"SaveImage\"}}}")}, Status: domain.WorkloadQueued})
	comfyHistoryRow(t, srv, "owner", "finished", "succeeded", "{\"prompt\":{\"1\":{\"class_type\":\"SaveImage\"}}}", comfyHistoryRecord("backend", "image"), "backend")
	create(&domain.Workload{Request: domain.WorkloadRequest{ID: "batch", OwnerID: "owner", Plane: domain.PlaneCreatorStudio, BatchID: "batch", Payload: json.RawMessage("{\"workflow\":{\"ref\":\"workflow@1\"},\"prompt\":\"private\"}")}, Status: domain.WorkloadSucceeded, InlineOutput: json.RawMessage("{\"continuation_ref\":\"continuation\",\"image\":\"private\"}")})
	create(&domain.Workload{Request: domain.WorkloadRequest{ID: "rig", OwnerID: "owner"}, Status: domain.WorkloadRunning, Decision: domain.AdmissionDecision{AcceleratorID: "gpu"}})
	check := func(name string, wantGets int, call func()) {
		t.Helper()
		before := c.gets
		lists := c.lists
		bytes := c.summaryBytes
		call()
		if c.gets-before != wantGets || c.lists != lists || c.summaryBytes-bytes > 20000 {
			t.Fatalf("%s: gets=%d lists=%d summary bytes=%d", name, c.gets-before, c.lists-lists, c.summaryBytes-bytes)
		}
	}
	check("comfy history", 1, func() {
		r := comfyHistoryRequest(t, srv, "comfy-reader-token", "/history")
		if r.Code != 200 || !strings.Contains(r.Body.String(), "finished") {
			t.Fatal(r.Code, r.Body.String())
		}
	})
	check("comfy queue", 1, func() {
		r := comfyHistoryRequest(t, srv, "comfy-reader-token", "/queue")
		if r.Code != 200 || !strings.Contains(r.Body.String(), "SaveImage") {
			t.Fatal(r.Code, r.Body.String())
		}
	})
	check("creator batch", 0, func() {
		r := httptest.NewRequest("GET", "/", nil)
		r.SetPathValue("batch_id", "batch")
		r.Header.Set("Authorization", "Bearer admin-token")
		w := httptest.NewRecorder()
		srv.handleCreatorBatchStatus(w, r)
		if w.Code != 200 || !strings.Contains(w.Body.String(), "workflow@1") || !strings.Contains(w.Body.String(), "continuation") {
			t.Fatal(w.Code, w.Body.String())
		}
	})
	srv.cfg.ComfyUI.TargetID = "ui-target"
	check("comfy UI mutation inventory", 0, func() {
		r := httptest.NewRequest("GET", "/", nil)
		rows := srv.comfyUIWorkloads(r, Principal{OwnerID: "owner"})
		if len(rows) != 1 {
			t.Fatalf("UI rows=%d", len(rows))
		}
	})
	check("comfy UI queue", 1, func() {
		r := httptest.NewRequest("GET", "/", nil)
		w := httptest.NewRecorder()
		srv.comfyUIQueue(w, r, Principal{OwnerID: "owner"}, "/queue")
		if !strings.Contains(w.Body.String(), "SaveImage") {
			t.Fatal(w.Body.String())
		}
	})
	check("smart plug", 0, func() {
		srv.cfg.SmartPlugs = []SmartPlugConfig{{NodeID: "rig", URL: "http://127.0.0.1:1", ControlEnabled: true}}
		_, err := srv.nodes.UpsertNode(context.Background(), &domain.Node{ID: "rig", Name: "Rig", SchedulingState: domain.SchedulingDisabled, Desired: domain.Desired{PowerControlMode: domain.PowerModeManual}, Accelerators: []domain.Accelerator{{ID: "gpu"}}})
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest("POST", "/admin/api/smart-plugs/rig/power", strings.NewReader("{\"state\":\"OFF\",\"confirm\":true,\"confirm_node_name\":\"Rig\",\"acknowledge_hard_power_cut\":true}"))
		r.Header.Set("Authorization", "Bearer admin-token")
		r.Header.Set("Idempotency-Key", "busy")
		r.RemoteAddr = "127.0.0.1:1234"
		w := httptest.NewRecorder()
		srv.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "active work") {
			t.Fatal(w.Code, w.Body.String())
		}
	})
	// Reading the initial websocket message exercises its inventory, before events.
	check("comfy websocket", 0, func() {
		server := httptest.NewServer(srv.Handler())
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		defer cancel()
		conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/ws", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer comfy-reader-token"}}})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.CloseNow()
		var msg map[string]any
		if err := wsjson.Read(ctx, conn, &msg); err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(msg)
		if !strings.Contains(string(b), "queue_remaining") {
			t.Fatal(string(b))
		}
	})
}

func TestHistoryCursorIncludesActiveOnlyOnFirstPage(t *testing.T) {
	srv, c := queryFixture(t)
	for _, id := range []string{"active-a", "active-b"} {
		if _, _, err := c.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: id, OwnerID: "alice-owner"}, Status: domain.WorkloadRunning, CreatedAt: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)}); err != nil {
			t.Fatal(err)
		}
	}
	path := "/api/v1/workloads?limit=499"
	seen := map[string]bool{}
	for page := 0; ; page++ {
		if page > 10 {
			t.Fatal("cursor did not terminate")
		}
		response := comfyHistoryRequest(t, srv, "alice-token", path)
		if response.Code != 200 {
			t.Fatal(response.Code, response.Body.String())
		}
		var rows []*domain.Workload
		if err := json.Unmarshal(response.Body.Bytes(), &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows) == 0 {
			break
		}
		active := 0
		for _, row := range rows {
			if seen[row.Request.ID] {
				t.Fatal("duplicate", row.Request.ID)
			}
			seen[row.Request.ID] = true
			if row.Status == domain.WorkloadRunning {
				active++
			}
		}
		if page == 0 && active != 2 || page > 0 && active != 0 {
			t.Fatalf("active rows on page %d: %d", page, active)
		}
		path = "/api/v1/workloads?limit=499&before=" + url.QueryEscape(response.Header().Get("X-Next-Before"))
	}
	if len(seen) != 2502 || c.gets != 0 || c.lists != 0 {
		t.Fatalf("seen=%d gets=%d lists=%d", len(seen), c.gets, c.lists)
	}
}

func TestWorkloadQueryEmptyOwnerRemainsScoped(t *testing.T) {
	srv, c := queryFixture(t)
	rows, err := srv.workloads.QuerySummaries(context.Background(), ownerWorkloadFilter(Principal{}))
	if err != nil || len(rows) != 0 || c.gets != 0 || c.lists != 0 {
		t.Fatalf("empty owner escaped its scope: rows=%d err=%v", len(rows), err)
	}
}
