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

func TestAllowedCalibrationReservationUses(t *testing.T) {
	for _, tc := range []struct {
		uses    []string
		allowed bool
	}{
		{[]string{}, true}, {[]string{"mining"}, false}, {[]string{"comfy"}, false},
		{[]string{"llm"}, true}, {[]string{"mining", "llm"}, true}, {[]string{"speech", "llm"}, true},
	} {
		if got := allowedCalibrationReservation(tc.uses); got != tc.allowed {
			t.Errorf("allowedCalibrationReservation(%v)=%v want %v", tc.uses, got, tc.allowed)
		}
	}
}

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
	manager.RegisterTarget(workloads.Target{ID: "node-a-router", NodeID: "node-a", AcceleratorID: "node-a-gpu0", Adapter: "llamacpp", Models: []string{"m"}, Enabled: true})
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
	_, err = s.workloadStore.(store.AcceleratorReservationStore).PutAcceleratorReservation(context.Background(), &store.AcceleratorReservation{AcceleratorID: "node-a-gpu0", ReservedFor: "comfy", SetBy: "admin", SetAt: time.Now()}, "reserve-cal-comfy")
	if err != nil {
		t.Fatal(err)
	}
	comfy := post("cal-four")
	if comfy.Code != 409 || !strings.Contains(comfy.Body.String(), "reserved_for_comfy") {
		t.Fatalf("ComfyUI card was not refused: %d %s", comfy.Code, comfy.Body.String())
	}
}

func TestCalibrationRunModelMustBeOfferedByEveryCardAndPersistsRequest(t *testing.T) {
	s, manager, stop := testServer(t)
	defer stop()
	s.commandSecret = []byte("0123456789abcdef0123456789abcdef")
	_, err := s.nodes.UpsertNode(context.Background(), &domain.Node{ID: "node-models", Observed: domain.Observed{Connectivity: domain.ConnectivityConnected}, Accelerators: []domain.Accelerator{{ID: "node-models-gpu0"}, {ID: "node-models-gpu1"}}})
	if err != nil {
		t.Fatal(err)
	}
	manager.RegisterTarget(workloads.Target{ID: "route-gpu0", NodeID: "node-models", AcceleratorID: "node-models-gpu0", Adapter: "llamacpp", Models: []string{"m"}, Enabled: true})
	connection := &nodeConnection{nodeID: "node-models", generation: 1, writeGate: make(chan struct{}, 1), done: make(chan struct{})}
	connection.writeGate <- struct{}{}
	connection.writeHook = func(context.Context, wsproto.Envelope) error { return nil }
	s.nodeConnMu.Lock()
	s.nodeConnections["node-models"] = connection
	s.nodeConnMu.Unlock()
	request := `{"node_id":"node-models","accelerator_ids":["node-models-gpu0","node-models-gpu1"],"models":["m"],"prompt_tokens":[128],"output_tokens":32,"slots":[],"speckv":false,"kv_types":["f16"],"draft":false,"budget_seconds":60,"apply":false}`
	post := func(key string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/admin/api/calibration-runs", strings.NewReader(request))
		r.RemoteAddr = "127.0.0.1:1"
		r.Header.Set("Authorization", "Bearer admin-token")
		r.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		return w
	}
	if response := post("models-missing"); response.Code != 400 {
		t.Fatalf("model offered by only one card accepted: %d %s", response.Code, response.Body.String())
	}
	manager.RegisterTarget(workloads.Target{ID: "route-gpu1", NodeID: "node-models", AcceleratorID: "node-models-gpu1", Adapter: "llamacpp", Models: []string{"m"}, Enabled: true})
	if response := post("models-ok"); response.Code != 202 {
		t.Fatalf("fully offered model rejected: %d %s", response.Code, response.Body.String())
	}
	get := httptest.NewRequest(http.MethodGet, "/admin/api/calibration-runs?node_id=node-models", nil)
	get.RemoteAddr = "127.0.0.1:1"
	get.Header.Set("Authorization", "Bearer admin-token")
	getResponse := httptest.NewRecorder()
	s.Handler().ServeHTTP(getResponse, get)
	var responseBody struct {
		Active managedCalibrationRun `json:"active"`
	}
	if getResponse.Code != 200 || json.Unmarshal(getResponse.Body.Bytes(), &responseBody) != nil || len(responseBody.Active.Request.AcceleratorIDs) != 2 {
		t.Fatalf("GET did not include the original request: %d %s", getResponse.Code, getResponse.Body.String())
	}
	events, err := s.workloadStore.ListAuditEvents(context.Background(), "calibration-runs", 100)
	if err != nil || len(events) != 1 {
		t.Fatalf("persisted run events = %d, %v", len(events), err)
	}
	var persisted managedCalibrationRun
	if err = json.Unmarshal(events[0].Payload, &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.Request.NodeID != "node-models" || len(persisted.Request.AcceleratorIDs) != 2 || persisted.Request.BudgetSeconds != 60 {
		t.Fatalf("original request not persisted: %+v", persisted.Request)
	}
	calibrationRunState.Lock()
	delete(calibrationRunState.active, "node-models")
	delete(calibrationRunState.history, "node-models")
	calibrationRunState.Unlock()
	s.loadCalibrationRunState(context.Background(), "node-models")
	calibrationRunState.Lock()
	restored := calibrationRunState.active["node-models"]
	calibrationRunState.Unlock()
	if restored.RunID == "" || len(restored.Request.AcceleratorIDs) != 2 {
		t.Fatalf("active run/request not restored: %+v", restored)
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
