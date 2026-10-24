package workloads

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestRuntimeShadowDefaultAndSpecificOptIn(t *testing.T) {
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	p := planner.Placement{ID: "cmp170-comfy-ui", Model: "comfy:*", RuntimeClass: "comfy"}
	if err := m.SetPlannerRuntime(context.Background(), "live", nil); err != nil {
		t.Fatal(err)
	}
	if m.plannerPlacementLive(p) || m.plannerLive("speech:*") {
		t.Fatal("runtime implicitly opted into live")
	}
	for _, entry := range []string{"comfy:*", "cmp170-comfy-ui", "comfy:cmp170-comfy-ui"} {
		if err := m.SetPlannerRuntime(context.Background(), "live", []string{entry}); err != nil {
			t.Fatal(err)
		}
		if !m.plannerPlacementLive(p) {
			t.Fatal("explicit opt-in ignored", entry)
		}
	}
	if err := m.SetPlannerRuntime(context.Background(), "shadow", []string{"comfy:*"}); err != nil {
		t.Fatal(err)
	}
	if m.plannerPlacementLive(p) {
		t.Fatal("kill switch ignored")
	}
}

func TestRuntimeSnapshotUsesHistoryAndCapabilityMemory(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	m.RegisterAdapter(NewSpeechAdapter(nil))
	_, err := b.UpsertNode(ctx, &domain.Node{ID: "n", Accelerators: []domain.Accelerator{{ID: "n-gpu0", VRAMTotalMB: 16000, VRAMFreeMB: 8000}}})
	if err != nil {
		t.Fatal(err)
	}
	m.RegisterTarget(Target{ID: "speech-n", NodeID: "n", Adapter: "speech", AcceleratorID: "n-gpu0", Models: []string{"whisper"}, Enabled: true, Slots: 1, StandaloneVRAMMB: 4000, StandaloneVRAMVerified: true})
	// Historical load size does not prove present residency; attribute the live process.
	m.ObserveRuntimeVRAM("n", []RuntimeVRAMObservation{{TargetID: "speech-n", AcceleratorID: "n-gpu0", Model: "whisper", PID: 19, VRAMUsedMB: 6000, SampledAt: time.Now().Add(-time.Millisecond)}})
	start, end := time.Now().Add(-time.Minute), time.Now().Add(-40*time.Second)
	payload, _ := json.Marshal(map[string]string{"model": "whisper", "operation": "transcribe", "artifact": "audio"})
	for _, w := range []*domain.Workload{
		{Request: domain.WorkloadRequest{ID: "finished", Adapter: "speech", Payload: payload}, Status: domain.WorkloadSucceeded, StartedAt: &start, FinishedAt: &end, CreatedAt: start, UpdatedAt: end},
		{Request: domain.WorkloadRequest{ID: "queued", Adapter: "speech", Payload: payload}, Status: domain.WorkloadQueued, CreatedAt: time.Now()},
	} {
		if _, _, err = b.CreateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	err = b.AppendCapability(ctx, capability.Record{ID: "runtime-load", At: time.Now(), Kind: "load", Load: &capability.LoadObservation{TargetID: "speech-n", Model: "speech:*", Cards: []string{"n-gpu0"}, Outcome: "loaded", WallSeconds: 4, Buffers: map[string]capability.Buffers{"n-gpu0": {Model: 6000}}}})
	if err != nil {
		t.Fatal(err)
	}
	s, err := m.PlannerSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Jobs) != 1 || s.Jobs[0].ServiceSeconds != 20 || s.Jobs[0].Model != "speech:*" || len(s.Jobs[0].EligibleTargets) != 1 {
		t.Fatalf("jobs: %+v", s.Jobs)
	}
	if len(s.Placements) != 1 || s.Placements[0].VRAMMiB["n-gpu0"] != 6000 || s.Placements[0].LoadSeconds != 4 {
		t.Fatalf("placements: %+v", s.Placements)
	}
}

func TestRuntimeExecutorSpeechStopStartAndRestart(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/unload" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	target := Target{ID: "speech-n", NodeID: "n", Adapter: "speech", AcceleratorID: "n-gpu0", Endpoint: server.URL, Enabled: true, Slots: 1, Models: []string{"whisper"}}
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	m.RegisterAdapter(NewSpeechAdapter(nil))
	m.RegisterTarget(target)
	if err := m.SetPlannerRuntime(ctx, "live", []string{"speech-n"}); err != nil {
		t.Fatal(err)
	}
	p := planner.Placement{ID: target.ID, NodeID: "n", Model: "speech:*", RuntimeClass: "speech", Cards: []string{"n-gpu0"}}
	a := store.PlannerAction{ID: "runtime-move", Action: planner.Action{Model: p.Model, Kind: "runtime-stop"}, State: "running", StartedAt: time.Now(), Steps: []store.PlannerStep{{Kind: "unload", Placement: p, Mechanism: "runtime"}, {Kind: "load", Placement: p, Mechanism: "runtime"}}}
	if err := b.SavePlannerAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err := m.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	if !m.plannerAdmissionBlocked(target, "whisper") || calls.Load() != 1 {
		t.Fatal("stop did not fence admission or use speech unload")
	}
	if err := b.SavePlannerAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	restored := NewManager(quietLogger(), b, time.Second)
	defer restored.Close()
	restored.RegisterAdapter(NewSpeechAdapter(nil))
	restored.RegisterTarget(target)
	advancePlannerTest(t, restored, b)
	if calls.Load() != 1 || restored.plannerAdmissionBlocked(target, "whisper") || restored.PlannerRuntime().Runtimes[target.ID].Paused {
		t.Fatal("restart repeated stop or failed to resume")
	}
}

func TestRuntimeExecutorWaitsForRunningWorkflow(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	m.RegisterAdapter(NewHTTPAdapter("comfy", "comfy", nil))
	target := Target{ID: "cmp170-comfy-ui", Adapter: "comfy", NodeID: "n", AcceleratorID: "n-gpu0", Enabled: true, Slots: 1, QueueRunning: 1}
	m.RegisterTarget(target)
	p := planner.Placement{ID: target.ID, NodeID: "n", RuntimeClass: "comfy", Model: "comfy:*", Cards: []string{"n-gpu0"}}
	a := store.PlannerAction{ID: "stop", Steps: []store.PlannerStep{{Kind: "unload", Placement: p}}}
	done, err := m.plannerRuntimeStep(ctx, &a, p, false)
	if err != nil || done {
		t.Fatalf("running workflow stopped: done=%v err=%v", done, err)
	}
}

func TestRuntimeExecutorComfyUsesObservedReclaim(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/reclaim" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		var body map[string]int64
		_ = json.NewDecoder(r.Body).Decode(&body)
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "runtime-cache", "tier": "cold_disk", "fencing_token": body["fencing_token"]})
	}))
	defer server.Close()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	m.RegisterAdapter(NewHTTPAdapter("comfy", "comfy", server.Client()))
	target := Target{ID: "comfy", Adapter: "comfy", NodeID: "n", AcceleratorID: "n-gpu0", Endpoint: server.URL, RuntimeProtocol: managedComfyProtocol, CapabilityVersion: "managed-comfy-v1", CapabilityRevision: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true}, Enabled: true, Slots: 1}
	m.RegisterTarget(target)
	if err := m.SetPlannerRuntime(ctx, "live", []string{"comfy:*"}); err != nil {
		t.Fatal(err)
	}
	p := planner.Placement{ID: target.ID, NodeID: "n", RuntimeClass: "comfy", Model: "comfy:*", Cards: []string{"n-gpu0"}}
	a := store.PlannerAction{ID: "stop-comfy", Action: planner.Action{Model: p.Model}, State: "running", StartedAt: time.Now(), Steps: []store.PlannerStep{{Kind: "unload", Placement: p}}}
	if err := b.SavePlannerAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	result := advancePlannerTest(t, m, b)
	if result.State != "succeeded" || calls.Load() != 1 || !m.runtimePaused(target.ID) {
		t.Fatalf("%+v calls=%d", result, calls.Load())
	}
}

func TestRuntimeIdleComfyExecutorLoads27BOnThreeCards(t *testing.T) {
	m, b, a := plannerExecutorFixture(t)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/reclaim" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		var body map[string]int64
		_ = json.NewDecoder(r.Body).Decode(&body)
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "runtime-cache", "tier": "cold_disk", "fencing_token": body["fencing_token"]})
	}))
	defer server.Close()
	m.RegisterAdapter(NewHTTPAdapter("comfy", "comfy", server.Client()))
	m.RegisterTarget(Target{ID: "comfy-6900xt", Adapter: "comfy", NodeID: "n", AcceleratorID: "n-gpu2", Endpoint: server.URL, RuntimeProtocol: managedComfyProtocol, CapabilityVersion: "managed-comfy-v1", CapabilityRevision: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true}, Enabled: true, Slots: 1, StandaloneVRAMMB: 10000, StandaloneVRAMVerified: true, Models: []string{"runtime-cache"}, ResidentModels: []string{"runtime-cache"}})
	// The loaded cache follows actual Comfy work; process presence alone is not hot evidence.
	m.noteRuntimeCacheWork(m.targetByID("comfy-6900xt"))
	m.ObserveRuntimeVRAM("n", []RuntimeVRAMObservation{{TargetID: "comfy-6900xt", AcceleratorID: "n-gpu2", Model: "runtime-cache", PID: 20, VRAMUsedMB: 10000, SampledAt: time.Now().Add(-time.Millisecond)}})
	if err := m.SetPlannerRuntime(context.Background(), "live", []string{"27B", "comfy:*"}); err != nil {
		t.Fatal(err)
	}
	if err := m.plannerPass(context.Background()); err != nil {
		t.Fatal(err)
	}
	result := advancePlannerTest(t, m, b)
	if result.State != "succeeded" || calls.Load() != 1 || !m.runtimePaused("comfy-6900xt") || !a.resident["n-route3/27B"] {
		t.Fatalf("%+v calls=%d events=%v", result, calls.Load(), a.events)
	}
}

func TestRuntimePausedSpeechResumesForNewUnknownWork(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	m.planner.queueIntervals = capability.Measure([]float64{time.Second.Seconds()})
	m.RegisterAdapter(NewSpeechAdapter(nil))
	target := Target{ID: "speech", NodeID: "n", Adapter: "speech", AcceleratorID: "n-gpu0", Models: []string{"whisper"}, Enabled: true, Slots: 1}
	m.RegisterTarget(target)
	if err := m.SetPlannerRuntime(ctx, "live", []string{"speech:*"}); err != nil {
		t.Fatal(err)
	}
	m.planner.mu.Lock()
	m.planner.runtimes = map[string]runtimePlacementState{target.ID: {Paused: true}}
	m.planner.mu.Unlock()
	payload, _ := json.Marshal(map[string]string{"model": "whisper", "artifact": "audio", "operation": "transcribe"})
	if _, _, err := b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "new-speech", Adapter: "speech", Payload: payload}, Status: domain.WorkloadQueued, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	result := advancePlannerTest(t, m, b)
	if result.State != "succeeded" || m.runtimePaused(target.ID) {
		t.Fatalf("new queue stranded: %+v", result)
	}
	w, err := b.GetWorkload(ctx, "new-speech")
	if err != nil || w.Status != domain.WorkloadQueued {
		t.Fatal("queue changed during runtime resume", w, err)
	}
}
