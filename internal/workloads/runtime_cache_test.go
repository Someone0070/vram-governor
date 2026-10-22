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
	llm := Target{ID: "llm", Adapter: "llamacpp", NodeID: "cmp170-node", CompanionAcceleratorIDs: []string{"cmp170-node-gpu2"}, AcceleratorID: "cmp170-node-gpu0", Enabled: true}
	comfy := Target{ID: "cmp170-video-managed", Adapter: "comfy", NodeID: "cmp170-node", AcceleratorID: "cmp170-node-gpu0", Endpoint: harness.URL, Enabled: true, RuntimeProtocol: managedComfyProtocol, CapabilityVersion: "managed-comfy-v1", CapabilityRevision: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true}}
	m.RegisterTarget(llm)
	m.RegisterTarget(comfy)
	sample := func(used int64, pid int) {
		e := m.cacheEvidence(m.targetByID(comfy.ID))
		reclaimed := e.reclaimed
		e.mu.Unlock()
		for !time.Now().After(reclaimed) {
		}
		at := time.Now().UTC()
		m.ObserveRuntimeVRAM("cmp170-node", []RuntimeVRAMObservation{
			{TargetID: comfy.ID, AcceleratorID: "cmp170-node-gpu0", PID: pid, VRAMUsedMB: used, SampledAt: at},
			{TargetID: comfy.ID, AcceleratorID: "cmp170-node-gpu2", PID: pid, VRAMUsedMB: 156, SampledAt: at},
			{TargetID: "gemma", AcceleratorID: "cmp170-node-gpu0", PID: 300, VRAMUsedMB: 11218, SampledAt: at},
			{TargetID: "gemma", AcceleratorID: "cmp170-node-gpu2", PID: 300, VRAMUsedMB: 15436, SampledAt: at},
			{TargetID: "glm-ocr", AcceleratorID: "cmp170-node-gpu2", PID: 400, VRAMUsedMB: 8934, SampledAt: at},
			{TargetID: "idle-router", AcceleratorID: "cmp170-node-gpu0", PID: 500, VRAMUsedMB: 0, SampledAt: at},
		})
	}
	admit := func(id int, want int) {
		t.Helper()
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(id), OwnerID: "o"}}
		ids, err := m.reclaimForeignTargets(ctx, llm, w, &domain.AcceleratorLease{AcceleratorID: "cmp170-node-gpu0", WorkloadID: w.Request.ID, FencingToken: int64(id)})
		if err != nil || len(ids) != want {
			t.Fatalf("admission %d: transitions=%v err=%v", id, ids, err)
		}
	}
	sample(182, 232)
	if m.runtimeCacheHot(comfy) {
		t.Fatal("advertisement/process presence alone proved hot")
	}
	admit(1, 1)
	// No new collector scan: repeated admissions must not starve idle evidence.
	if !m.runtimeCacheCold(m.targetByID(comfy.ID)) {
		t.Fatal("not cold after sample")
	}
	for i := 2; i <= 10; i++ {
		// The agent may transmit the same collector scan on later telemetry ticks.
		value, _ := m.progress.runtimeVRAM.Load(comfy.NodeID)
		m.ObserveRuntimeVRAM(comfy.NodeID, value.(runtimeVRAMSnapshot).processes)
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
	admit(12, 0) // unchanged cached scan after work was reclaimed
	sample(182, 232)
	rows, err := backing.ListResidencyTransitions(ctx, 0)
	if err != nil || calls != 2 || len(rows) != 2 {
		t.Fatalf("calls=%d rows=%d err=%v", calls, len(rows), err)
	}
	// Beginning an unsuccessful/indeterminate command revokes the old success.
	m.beginRuntimeCacheReclaim(comfy)
	sample(182, 232)
	if m.runtimeCacheCold(comfy) {
		t.Fatal("pending reclaim reused old success")
	}
	m.noteRuntimeCacheReclaimed(comfy)
	sample(182, 232)
	// A measured allocation above idle must force another reclaim.
	sample(183, 232)
	if !m.runtimeCacheHot(comfy) {
		t.Fatal("above-idle process allocation did not prove hot")
	}
	admit(13, 1)
	admit(14, 0) // the rising scan was consumed by the successful reclaim
	sample(182, 232)
	admit(15, 0)
	if calls != 3 {
		t.Fatalf("VRAM rise caused %d total reclaims, want 3", calls)
	}
	sample(182, 233)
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

func TestRuntimeCacheSampleEvidenceReasons(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Minute)
	target := Target{ID: "cmp170-video-managed", Adapter: "comfy", NodeID: "cmp170-node", AcceleratorID: "cmp170-node-gpu0", RuntimeProtocol: managedComfyProtocol, SupportsAcceleratorReclaim: true}
	now := time.Now().UTC()
	row := RuntimeVRAMObservation{TargetID: target.ID, AcceleratorID: target.AcceleratorID, PID: 232, VRAMUsedMB: 182, SampledAt: now}
	tests := []struct {
		name, reason string
		mutate       func(*runtimeVRAMSnapshot)
	}{
		{"production_extra_card", "", func(s *runtimeVRAMSnapshot) {
			s.processes = append(s.processes, RuntimeVRAMObservation{TargetID: target.ID, AcceleratorID: "cmp170-node-gpu2", PID: 232, VRAMUsedMB: 156, SampledAt: now})
		}},
		{"unowned_invalid_row", "", func(s *runtimeVRAMSnapshot) {
			s.processes = append(s.processes, RuntimeVRAMObservation{TargetID: target.ID, AcceleratorID: "cmp170-node-gpu2"})
		}},
		{"missing_time", "sample_time_missing:" + target.AcceleratorID, func(s *runtimeVRAMSnapshot) { s.processes[0].SampledAt = time.Time{} }},
		{"future_time", "sample_after_snapshot:" + target.AcceleratorID, func(s *runtimeVRAMSnapshot) { s.processes[0].SampledAt = now.Add(time.Second) }},
		{"stale_sample", "sample_stale:" + target.AcceleratorID, func(s *runtimeVRAMSnapshot) { s.processes[0].SampledAt = now.Add(-2 * m.leaseTTL) }},
		{"stale_snapshot", "snapshot_stale", func(s *runtimeVRAMSnapshot) { s.at = now.Add(-2 * m.leaseTTL) }},
		{"ambiguous_pid", "multiple_pids:" + target.AcceleratorID, func(s *runtimeVRAMSnapshot) { other := row; other.PID++; s.processes = append(s.processes, other) }},
		{"missing_owned_card", "card_sample_missing:" + target.AcceleratorID, func(s *runtimeVRAMSnapshot) { s.processes = nil }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := runtimeVRAMSnapshot{at: now, processes: []RuntimeVRAMObservation{row}}
			tc.mutate(&snapshot)
			m.progress.runtimeVRAM.Store(target.NodeID, snapshot)
			_, reason := m.cacheSamplesReason(target)
			if reason != tc.reason {
				t.Fatalf("reason=%q want %q", reason, tc.reason)
			}
		})
	}
}

func TestRuntimeCacheBaselineLowersAndIdentityResets(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Minute)
	target := Target{ID: "comfy", Adapter: "comfy", NodeID: "n", AcceleratorID: "gpu0", RuntimeProtocol: managedComfyProtocol, SupportsAcceleratorReclaim: true}
	m.RegisterTarget(target)
	sample := func(used int64) {
		e := m.cacheEvidence(target)
		reclaimed := e.reclaimed
		e.mu.Unlock()
		for !time.Now().After(reclaimed) {
		}
		m.ObserveRuntimeVRAM("n", []RuntimeVRAMObservation{{TargetID: target.ID, AcceleratorID: "gpu0", PID: 232, VRAMUsedMB: used, SampledAt: time.Now().UTC()}})
	}
	sample(182)
	m.beginRuntimeCacheReclaim(target)
	m.noteRuntimeCacheReclaimed(target)
	sample(180)
	e := m.cacheEvidence(target)
	idle := e.idle["gpu0"].used
	e.mu.Unlock()
	if idle != 180 {
		t.Fatalf("idle=%d", idle)
	}
	sample(181)
	cold, hot, reason := m.runtimeCacheDecision(target)
	if cold || !hot || reason != "above_idle_baseline:gpu0" {
		t.Fatalf("cold=%v hot=%v reason=%s", cold, hot, reason)
	}
	target.RuntimeIdentity = "replacement"
	cold, _, reason = m.runtimeCacheDecision(target)
	if cold || reason != "successful_reclaim_missing" {
		t.Fatalf("replacement inherited evidence: cold=%v reason=%s", cold, reason)
	}
}
