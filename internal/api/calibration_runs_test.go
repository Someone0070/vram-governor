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
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
	"vram-governor/internal/wsproto"
)

func TestCalibrationRunRequestValidation(t *testing.T) {
	valid := calibrationRunRequest{NodeID: "node-a", AcceleratorIDs: []string{"node-a-gpu0"}, Models: []string{"m"}, PromptTokens: []int{128, 512}, OutputTokens: 64, Slots: []int{1, 4}, KVTypes: []string{"f16", "q8_0"}, BudgetSeconds: 900}
	if err := validateCalibrationRunRequest(valid); err != nil {
		t.Fatal(err)
	}
	bad := valid
	bad.BudgetSeconds = 14401
	if err := validateCalibrationRunRequest(bad); err == nil {
		t.Fatal("accepted excessive budget")
	}
	bad = valid
	bad.Slots = make([]int, 33)
	if err := validateCalibrationRunRequest(bad); err == nil {
		t.Fatal("accepted excessive slot list")
	}
}

func TestCalibrationRunOneActiveAndMiningReservation(t *testing.T) {
	s, manager, stop := testServer(t)
	defer stop()
	s.commandSecret = []byte("0123456789abcdef0123456789abcdef")
	_, err := s.nodes.UpsertNode(context.Background(), &domain.Node{ID: "node-a", Observed: domain.Observed{Connectivity: domain.ConnectivityConnected}, Accelerators: []domain.Accelerator{{ID: "node-a-gpu0"}}})
	if err != nil {
		t.Fatal(err)
	}
	manager.RegisterTarget(workloads.Target{ID: "node-a-router", NodeID: "node-a", Adapter: "llamacpp", Models: []string{"m"}, Enabled: true})
	connection := &nodeConnection{nodeID: "node-a", generation: 1, writeGate: make(chan struct{}, 1), done: make(chan struct{})}
	connection.writeGate <- struct{}{}
	connection.writeHook = func(context.Context, wsproto.Envelope) error { return nil }
	s.nodeConnMu.Lock()
	s.nodeConnections["node-a"] = connection
	s.nodeConnMu.Unlock()
	request := `{"node_id":"node-a","accelerator_ids":["node-a-gpu0"],"models":["m"],"prompt_tokens":[128],"output_tokens":32,"slots":[],"speckv":false,"kv_types":["f16"],"draft":false,"budget_seconds":60,"apply":false}`
	post := func(key string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/admin/api/calibration-runs", strings.NewReader(request))
		r.RemoteAddr = "127.0.0.1:1"
		r.Header.Set("Authorization", "Bearer admin-token")
		r.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		return w
	}
	first := post("cal-one")
	if first.Code != 202 {
		t.Fatalf("start status %d: %s", first.Code, first.Body.String())
	}
	second := post("cal-two")
	if second.Code != 409 {
		t.Fatalf("second active status %d: %s", second.Code, second.Body.String())
	}
	if _, err := s.workloadStore.(store.AcceleratorReservationStore).PutAcceleratorReservation(context.Background(), &store.AcceleratorReservation{AcceleratorID: "node-a-gpu0", ReservedFor: "mining", SetBy: "admin", SetAt: time.Now()}, "reserve-cal-card"); err != nil {
		t.Fatal(err)
	}
	calibrationRunState.Lock()
	delete(calibrationRunState.active, "node-a")
	calibrationRunState.Unlock()
	reserved := post("cal-three")
	if reserved.Code != 409 || !strings.Contains(reserved.Body.String(), "reserved_for_mining") {
		t.Fatalf("mining card was not refused: %d %s", reserved.Code, reserved.Body.String())
	}
}

func TestCalibrationRunCancelAndProgressMerge(t *testing.T) {
	s, _, stop := testServer(t)
	defer stop()
	s.commandSecret = []byte("0123456789abcdef0123456789abcdef")
	now := time.Now().UTC()
	calibrationRunState.Lock()
	calibrationRunState.active["node-a"] = managedCalibrationRun{CalibrationRun: CalibrationRun{RunID: "run-cancel", StartedAt: now, Outcome: "running"}, NodeID: "node-a"}
	calibrationRunState.Unlock()
	r := httptest.NewRequest(http.MethodDelete, "/admin/api/calibration-runs/run-cancel", nil)
	r.RemoteAddr = "127.0.0.1:1"
	r.Header.Set("Authorization", "Bearer admin-token")
	r.Header.Set("Idempotency-Key", "cancel-once")
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 202 {
		t.Fatalf("cancel status %d: %s", w.Code, w.Body.String())
	}
	var progress CalibrationRun
	if err := json.Unmarshal([]byte(`{"run_id":"run-progress","started_at":"2026-11-21T00:00:00Z","outcome":"running","cards":["gpu0"],"models":[{"model":"m","phase":"benchmark","progress":35,"live":{"concurrency":1,"tg":10}}]}`), &progress); err != nil {
		t.Fatal(err)
	}
	calibrationRunState.Lock()
	calibrationRunState.active["node-progress"] = managedCalibrationRun{CalibrationRun: CalibrationRun{RunID: progress.RunID, Outcome: "running"}, NodeID: "node-progress"}
	calibrationRunState.Unlock()
	recordManagedCalibrationProgress("node-progress", progress)
	calibrationRunState.Lock()
	got := calibrationRunState.active["node-progress"]
	calibrationRunState.Unlock()
	if len(got.Models) != 1 || got.Models[0]["phase"] != "benchmark" {
		t.Fatalf("progress was not merged: %+v", got)
	}
}
