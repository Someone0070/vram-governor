package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestMiningReservationUnloadsSimpleLLMRouteOnceWhenIdle(t *testing.T) {
	var unloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/models/unload":
			unloads.Add(1)
			w.WriteHeader(http.StatusOK)
		case "/v1/models":
			_, _ = fmt.Fprint(w, `{"data":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	target := simpleTestTarget("route", server.URL, "model", []string{"model"}, 1)
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing, target)
	m.mu.Lock()
	m.acceleratorReservations = map[string]store.AcceleratorReservation{"route-gpu": {AcceleratorID: "route-gpu", ReservedFor: "mining"}}
	m.mu.Unlock()
	m.reconcileSimpleLLMReservationUnloads(context.Background())
	m.reconcileSimpleLLMReservationUnloads(context.Background())
	if got := unloads.Load(); got != 1 {
		t.Fatalf("idle reserved route unload requests=%d, want 1", got)
	}
}

func TestMiningReservationUnloadsSimpleLLMRouteOnlyAfterIdleAndNeverUnreserved(t *testing.T) {
	var unloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/models/unload":
			unloads.Add(1)
			w.WriteHeader(http.StatusOK)
		case "/v1/models":
			_, _ = fmt.Fprint(w, `{"data":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	target := simpleTestTarget("route", server.URL, "model", []string{"model"}, 1)
	m := newSimpleSchedulerManager(t, store.NewMemoryStore(), target)
	m.mu.Lock()
	m.acceleratorReservations = map[string]store.AcceleratorReservation{"route-gpu": {AcceleratorID: "route-gpu", ReservedFor: "comfy"}}
	m.mu.Unlock()
	m.simpleLLM.mu.Lock()
	m.simpleLLM.routes["route"] = &simpleLLMRouteState{currentModel: "model", inFlight: 1, failedUntil: make(map[string]time.Time)}
	m.simpleLLM.mu.Unlock()
	m.reconcileSimpleLLMReservationUnloads(context.Background())
	if got := unloads.Load(); got != 0 {
		t.Fatalf("in-flight reserved route unloaded %d times", got)
	}
	m.simpleLLM.mu.Lock()
	m.simpleLLM.routes["route"].inFlight = 0
	m.simpleLLM.mu.Unlock()
	m.reconcileSimpleLLMReservationUnloads(context.Background())
	if got := unloads.Load(); got != 1 {
		t.Fatalf("idle transition did not unload exactly once: %d", got)
	}
	m.mu.Lock()
	m.acceleratorReservations = nil
	m.mu.Unlock()
	m.simpleLLM.mu.Lock()
	m.simpleLLM.routes["route"].currentModel = "model"
	m.simpleLLM.routes["route"].reservationUnloadAttempt = time.Time{}
	m.simpleLLM.mu.Unlock()
	m.reconcileSimpleLLMReservationUnloads(context.Background())
	if got := unloads.Load(); got != 1 {
		t.Fatalf("unreserved route was unloaded: %d", got)
	}
}

func TestAcceleratorReservationBlocksWholeSplitTarget(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	m.SetAcceleratorReservations([]*store.AcceleratorReservation{{AcceleratorID: "gpu0", ReservedFor: "comfy"}})
	target := Target{ID: "split", Adapter: "llamacpp", AcceleratorID: "gpu1", CompanionAcceleratorIDs: []string{"gpu0", "gpu2"}}
	if got := m.reservationBlocker(target, "llm"); got != "card gpu0 is reserved for comfy (no llm)" {
		t.Fatalf("blocker=%q", got)
	}
	if got := m.reservationBlocker(target, "comfy"); got != "" {
		t.Fatalf("ComfyUI blocked by its own reservation: %q", got)
	}
	clear := store.AcceleratorReservation{AcceleratorID: "gpu0", ReservedFor: "none"}
	m.SetAcceleratorReservations([]*store.AcceleratorReservation{&clear})
	if got := m.reservationBlocker(target, "llm"); got != "" {
		t.Fatalf("unreserved target remained blocked: %q", got)
	}
}

func TestAcceleratorReservationKeepsAlternateLLMRoutesAndUnreserveRestoresAll(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	targets := []Target{
		{ID: "cmp170-llm", Adapter: "llamacpp", AcceleratorID: "gpu0"},
		{ID: "cmp170-llm-gpu1", Adapter: "llamacpp", AcceleratorID: "gpu1"},
		{ID: "cmp170-llm-gpu2", Adapter: "llamacpp", AcceleratorID: "gpu2"},
		{ID: "cmp170-llm-split", Adapter: "llamacpp", AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1"}},
		{ID: "cmp170-llm-gpus1-2", Adapter: "llamacpp", AcceleratorID: "gpu1", CompanionAcceleratorIDs: []string{"gpu2"}},
	}
	m.SetAcceleratorReservations([]*store.AcceleratorReservation{{AcceleratorID: "gpu0", ReservedFor: "comfy"}})
	eligible, blockers := m.filterReservedTargets(targets, "llm")
	if len(eligible) != 3 || len(blockers) != 2 {
		t.Fatalf("eligible=%v blockers=%v", targetIDs(eligible), blockers)
	}
	for _, id := range targetIDs(eligible) {
		if id == "cmp170-llm" || id == "cmp170-llm-split" {
			t.Fatalf("route using gpu0 stayed eligible: %v", targetIDs(eligible))
		}
	}
	m.SetAcceleratorReservations(nil)
	eligible, blockers = m.filterReservedTargets(targets, "llm")
	if len(eligible) != len(targets) || len(blockers) != 0 {
		t.Fatalf("unreserve did not restore routes: eligible=%v blockers=%v", targetIDs(eligible), blockers)
	}
}

func targetIDs(targets []Target) []string {
	ids := make([]string, 0, len(targets))
	for _, target := range targets {
		ids = append(ids, target.ID)
	}
	return ids
}

func TestAcceleratorReservationRemovesPlannerCandidateWithReason(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	m.RegisterTarget(Target{ID: "llm-gpu0", NodeID: "node", Adapter: "llamacpp", AcceleratorID: "gpu0", Enabled: true})
	m.SetAcceleratorReservations([]*store.AcceleratorReservation{{AcceleratorID: "gpu0", ReservedFor: "comfy"}})
	snapshot := planner.Snapshot{Candidates: []planner.Placement{{ID: "llm-gpu0", NodeID: "node", Model: "qwen", Cards: []string{"gpu0"}}}}
	filtered := m.filterPlannerCandidates(snapshot)
	if len(filtered.Candidates) != 0 {
		t.Fatalf("reserved route remained planner-eligible: %+v", filtered.Candidates)
	}
	found := false
	m.planner.mu.Lock()
	removedRows := append([]removedPlannerCandidate(nil), m.planner.candidateStatus.Removed...)
	m.planner.mu.Unlock()
	for _, removed := range removedRows {
		if strings.Contains(removed.Reason, "reserved for comfy") {
			found = true
		}
	}
	if !found {
		t.Fatalf("planner removal did not explain reservation: %+v", filtered.Removed)
	}
}

func TestAcceleratorReservationLoadsAfterManagerReconstruction(t *testing.T) {
	backing := store.NewMemoryStore()
	if _, err := backing.PutAcceleratorReservation(context.Background(), &store.AcceleratorReservation{AcceleratorID: "gpu0", ReservedFor: "comfy", SetBy: "admin"}, "restart-key"); err != nil {
		t.Fatal(err)
	}
	for restart := 0; restart < 2; restart++ {
		manager := NewManager(quietLogger(), backing, time.Second)
		manager.RegisterTarget(Target{ID: "llm-gpu0", Adapter: "llamacpp", AcceleratorID: "gpu0", Enabled: true})
		if got := manager.reservationBlocker(manager.Targets()[0], "llm"); got != "card gpu0 is reserved for comfy (no llm)" {
			t.Fatalf("manager reconstruction %d lost reservation: %q", restart, got)
		}
	}
}

func TestAcceleratorReservationBlockerUsesMatrix(t *testing.T) {
	target := Target{ID: "route", AcceleratorID: "gpu0"}
	tests := []struct {
		name    string
		uses    []string
		class   string
		blocked bool
	}{
		{"empty llm", []string{}, "llm", false}, {"empty comfy", []string{}, "comfy", false}, {"empty speech", []string{}, "speech", false},
		{"mining llm", []string{"mining"}, "llm", true}, {"mining comfy", []string{"mining"}, "comfy", true}, {"mining speech", []string{"mining"}, "speech", true},
		{"mining comfy allows comfy", []string{"comfy", "mining"}, "comfy", false}, {"mining comfy blocks llm", []string{"comfy", "mining"}, "llm", true}, {"mining comfy blocks speech", []string{"comfy", "mining"}, "speech", true},
		{"llm speech allows llm", []string{"llm", "speech"}, "llm", false}, {"llm speech allows speech", []string{"llm", "speech"}, "speech", false}, {"llm speech blocks comfy", []string{"llm", "speech"}, "comfy", true},
		{"unclassified never blocked", []string{"mining"}, "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewManager(nil, store.NewMemoryStore(), time.Minute)
			m.SetAcceleratorReservations([]*store.AcceleratorReservation{{AcceleratorID: "gpu0", Uses: tc.uses}})
			got := m.reservationBlocker(target, tc.class)
			if (got != "") != tc.blocked {
				t.Fatalf("blocker=%q blocked=%v want %v", got, got != "", tc.blocked)
			}
		})
	}
}

// A model loaded behind the controller's back (autocal on a Mining-only card)
// is unloaded too: the router's /models list is the truth (2026-11-22).
func TestMiningReservationUnloadsModelsTheRouterReportsLoaded(t *testing.T) {
	var unloaded []string
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/models":
			_, _ = fmt.Fprint(w, `{"data":[{"id":"stray","status":{"value":"loaded"}},{"id":"idle","status":{"value":"unloaded"}}]}`)
		case "/models/unload":
			var body struct {
				Model string `json:"model"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			unloaded = append(unloaded, body.Model)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case "/v1/models":
			_, _ = fmt.Fprint(w, `{"data":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	target := simpleTestTarget("route", server.URL, "", []string{"model"}, 1)
	target.ResidentModels = nil
	m := newSimpleSchedulerManager(t, store.NewMemoryStore(), target)
	m.mu.Lock()
	m.acceleratorReservations = map[string]store.AcceleratorReservation{"route-gpu": {AcceleratorID: "route-gpu", ReservedFor: "mining"}}
	m.mu.Unlock()
	m.simpleLLM.mu.Lock()
	m.simpleLLM.routes["route"] = &simpleLLMRouteState{failedUntil: make(map[string]time.Time)}
	m.simpleLLM.mu.Unlock()
	m.reconcileSimpleLLMReservationUnloads(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if len(unloaded) != 1 || unloaded[0] != "stray" {
		t.Fatalf("unloaded %v, want [stray]", unloaded)
	}
}
