package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestIdleManagedComfyRepeatedAdmissions(t *testing.T) {
	ctx := context.Background()
	calls := 0
	harness := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var body struct {
			FencingToken int64 `json:"fencing_token"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "runtime-cache", "tier": "cold_disk", "fencing_token": body.FencingToken})
	}))
	defer harness.Close()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	m.RegisterAdapter(NewHTTPAdapter("comfy", "comfy", harness.Client()))
	llm := Target{ID: "llm", Adapter: "llamacpp", NodeID: "n", CompanionAcceleratorIDs: []string{"gpu1"}, AcceleratorID: "gpu0", Enabled: true}
	comfy := Target{ID: "comfy", Adapter: "comfy", NodeID: "n", AcceleratorID: "gpu0", Endpoint: harness.URL, Enabled: true, RuntimeProtocol: managedComfyProtocol, CapabilityVersion: "managed-comfy-v1", CapabilityRevision: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true}}
	m.RegisterTarget(llm)
	m.RegisterTarget(comfy)
	sample := func(used int64, pid int) {
		e := m.cacheEvidence(m.targetByID(comfy.ID))
		reclaimed := e.reclaimed
		e.mu.Unlock()
		for !time.Now().After(reclaimed) {
		}
		m.ObserveRuntimeVRAM("n", []RuntimeVRAMObservation{{TargetID: comfy.ID, AcceleratorID: "gpu0", Model: "runtime-cache", PID: pid, VRAMUsedMB: used, SampledAt: time.Now().UTC()}})
	}
	admit := func(id int, want int) {
		t.Helper()
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(id), OwnerID: "o"}}
		ids, err := m.reclaimForeignTargets(ctx, llm, w, &domain.AcceleratorLease{AcceleratorID: "gpu0", WorkloadID: w.Request.ID, FencingToken: int64(id)})
		if err != nil || len(ids) != want {
			t.Fatalf("admission %d: transitions=%v err=%v", id, ids, err)
		}
	}
	sample(200, 42)
	if m.runtimeCacheHot(comfy) {
		t.Fatal("advertisement/process presence alone proved hot")
	}
	admit(1, 1)
	sample(200, 42) // measured post-reclaim process idle footprint
	if !m.runtimeCacheCold(m.targetByID(comfy.ID)) {
		t.Fatal("not cold after sample")
	}
	for i := 2; i <= 10; i++ {
		m.RegisterTarget(comfy)
		admit(i, 0)
	}
	if calls != 1 || m.RuntimeCacheReclaimSkips() != 9 {
		t.Fatalf("calls=%d skips=%d", calls, m.RuntimeCacheReclaimSkips())
	}
	reclaimer, _ := m.adapters["comfy"].(AcceleratorReclaimer)
	direct, directErr := m.transitionRuntimeCache(ctx, reclaimer, m.targetByID(comfy.ID), &domain.Workload{Request: domain.WorkloadRequest{ID: "direct"}}, nil, "progress_reclaim")
	if directErr != nil || direct != nil || calls != 1 || m.RuntimeCacheReclaimSkips() != 10 {
		t.Fatalf("direct cold reclaim: transition=%+v err=%v calls=%d", direct, directErr, calls)
	}
	// This is the same hook used immediately before Start/StartAsync/Resume.
	m.noteRuntimeCacheWork(comfy)
	if !m.runtimeCacheHot(comfy) {
		t.Fatal("Comfy dispatch did not invalidate cold evidence")
	}
	admit(11, 1)
	sample(200, 42)
	admit(12, 0)
	rows, err := backing.ListResidencyTransitions(ctx, 0)
	if err != nil || calls != 2 || len(rows) != 2 {
		t.Fatalf("calls=%d rows=%d err=%v", calls, len(rows), err)
	}
	// Beginning an unsuccessful/indeterminate command revokes the old success.
	m.beginRuntimeCacheReclaim(comfy)
	sample(200, 42)
	if m.runtimeCacheCold(comfy) {
		t.Fatal("pending reclaim reused old success")
	}
	m.noteRuntimeCacheReclaimed(comfy)
	sample(200, 42)
	// A measured allocation above idle must force another reclaim.
	sample(201, 42)
	if !m.runtimeCacheHot(comfy) {
		t.Fatal("above-idle process allocation did not prove hot")
	}
	admit(13, 1)
	sample(200, 43)
	if m.runtimeCacheCold(comfy) {
		t.Fatal("replacement process inherited old process proof")
	}
}

func TestRuntimeCacheAdvertisementRequiresEvidence(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	target := Target{ID: "comfy", Adapter: "comfy", NodeID: "n", AcceleratorID: "gpu0", Enabled: true, SupportsModelLifecycle: true, SupportsAcceleratorReclaim: true, RuntimeProtocol: managedComfyProtocol, Models: []string{"runtime-cache"}, ResidentModels: []string{"runtime-cache"}}
	m.RegisterTarget(target)
	row, err := backing.GetModelResidency(ctx, target.ID, "runtime-cache")
	if err != nil || row == nil || row.ObservedTier != domain.ResidencyColdDisk {
		t.Fatalf("unproven advertisement: row=%+v err=%v", row, err)
	}
	m.noteRuntimeCacheWork(target)
	m.RegisterTarget(target)
	row, err = backing.GetModelResidency(ctx, target.ID, "runtime-cache")
	if err != nil || row.ObservedTier != domain.ResidencyHotVRAM {
		t.Fatalf("job evidence: row=%+v err=%v", row, err)
	}
}
