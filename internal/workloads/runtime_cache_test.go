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
	for _, lifecycle := range []bool{false, true} {
		t.Run(fmt.Sprintf("lifecycle_%t", lifecycle), func(t *testing.T) {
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
			llm := Target{ID: "cmp170-node-cmp170-llm-split", Adapter: "llamacpp", NodeID: "cmp170-node", CompanionAcceleratorIDs: []string{"cmp170-node-gpu1"}, AcceleratorID: "cmp170-node-gpu0", Enabled: true}
			comfy := Target{ID: "cmp170-video-managed", Adapter: "comfy", NodeID: "cmp170-node", AcceleratorID: "cmp170-node-gpu0", Endpoint: harness.URL, Enabled: true, RuntimeProtocol: managedComfyProtocol, CapabilityVersion: "managed-comfy-v1", CapabilityRevision: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true}}
			comfy.SupportsModelLifecycle = lifecycle
			comfy.Models = []string{"runtime-cache"}
			comfy.ResidentModels = []string{"runtime-cache"}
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
				w := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(id), OwnerID: "home", Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"gemma-4-31b-it"}`)}}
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
			assertCounts := func(skipped, issued uint64, skipReason, issueReason string) {
				t.Helper()
				view := m.RuntimeCacheEvidence()[0]
				if view["reclaims_skipped"] != skipped || view["reclaims_issued"] != issued || view["last_skip_reason"] != skipReason || view["last_issue_reason"] != issueReason {
					t.Fatalf("reclaim counters: %+v", view)
				}
			}
			assertCounts(0, 1, "", "successful_reclaim_missing")
			// No new collector scan: repeated admissions must not starve idle evidence.
			if !m.runtimeCacheCold(m.targetByID(comfy.ID)) {
				t.Fatal("not cold after sample")
			}
			for i := 2; i <= 10; i++ {
				// The agent may transmit the same collector scan on later telemetry ticks.
				value, _ := m.progress.runtimeVRAM.Load(comfy.NodeID)
				m.ObserveRuntimeVRAM(comfy.NodeID, value.(runtimeVRAMSnapshot).processes)
				if i%2 == 0 {
					sample(182, 232)
				} // fresh ten-second collector scans also stay cold
				m.RegisterTarget(comfy)
				admit(i, 0)
			}
			if calls != 1 || m.RuntimeCacheReclaimSkips() != 9 {
				t.Fatalf("calls=%d skips=%d", calls, m.RuntimeCacheReclaimSkips())
			}
			assertCounts(9, 1, "reclaimed_at_or_below_idle", "successful_reclaim_missing")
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
			assertCounts(10, 2, "reclaimed_at_or_below_idle", "work_since_reclaim")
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
			assertCounts(11, 3, "reclaimed_scan_unchanged", "above_idle_baseline:cmp170-node-gpu0")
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
		})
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

// Each telemetry message carries the scan started by the previous tick.
// Exercise admissions between deliveries, not just immediately after a scan.
func TestRuntimeCacheAsyncSamplesBetweenAdmissions(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Minute)
	adapter := &progressReclaimer{admissionLifecycleAdapter: newAdmissionLifecycleAdapter("comfy")}
	m.RegisterAdapter(adapter)
	selected := Target{ID: "cmp170-node-cmp170-llm-split", Adapter: "llamacpp", NodeID: "cmp170-node", AcceleratorID: "cmp170-node-gpu0", CompanionAcceleratorIDs: []string{"cmp170-node-gpu1"}, Enabled: true}
	target := Target{ID: "cmp170-video-managed", Adapter: "comfy", NodeID: selected.NodeID, AcceleratorID: selected.AcceleratorID, Enabled: true, RuntimeProtocol: managedComfyProtocol, CapabilityVersion: "managed-comfy-v1", CapabilityRevision: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true}}
	m.RegisterTarget(selected)
	m.RegisterTarget(target)
	target = m.targetByID(target.ID)
	now := time.Now().UTC()
	cadence := 10 * time.Second // production cadence, not a controller tuning value
	rows := func(at time.Time) []RuntimeVRAMObservation {
		return []RuntimeVRAMObservation{
			{TargetID: target.ID, AcceleratorID: target.AcceleratorID, PID: 232, VRAMUsedMB: 182, SampledAt: at},
			{TargetID: target.ID, AcceleratorID: "cmp170-node-gpu2", PID: 232, VRAMUsedMB: 156, SampledAt: at},
			{TargetID: selected.ID, AcceleratorID: selected.AcceleratorID, PID: 300, VRAMUsedMB: 11218, SampledAt: at},
			{TargetID: selected.ID, AcceleratorID: "cmp170-node-gpu1", PID: 300, VRAMUsedMB: 15436, SampledAt: at},
		}
	}
	// Issue the initial reclaim, then advance its timestamp on the fixture's
	// virtual timeline; no wall-clock sleep or second command is needed.
	initial := now.Add(-4 * cadence)
	m.observeRuntimeVRAM(target.NodeID, rows(initial), initial)
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "initial", OwnerID: "home"}}
	tr, err := m.transitionRuntimeCache(ctx, adapter, target, w, &domain.AcceleratorLease{AcceleratorID: target.AcceleratorID, WorkloadID: w.Request.ID, FencingToken: 1}, "cross_adapter_reclaim")
	if err != nil || tr == nil {
		t.Fatalf("initial reclaim: %+v %v", tr, err)
	}
	e := m.cacheEvidence(target)
	e.reclaimed = initial
	e.mu.Unlock()
	// The current message arrived four seconds ago with a ten-second-old scan.
	receipt := now.Add(-4 * time.Second)
	m.observeRuntimeVRAM(target.NodeID, rows(receipt.Add(-2*cadence)), receipt.Add(-cadence))
	m.observeRuntimeVRAM(target.NodeID, rows(receipt.Add(-cadence)), receipt)
	payload, _ := json.Marshal(map[string]string{"model": "gemma-4-31b-it"})
	for i := 0; i < 10; i++ {
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("edge-%d", i), OwnerID: "home", Adapter: "llamacpp", Payload: payload}}
		ids, err := m.reclaimForeignTargets(ctx, selected, w, &domain.AcceleratorLease{AcceleratorID: selected.AcceleratorID, WorkloadID: w.Request.ID, FencingToken: int64(i + 1)})
		if err != nil || len(ids) != 0 {
			t.Fatalf("admission %d: transitions=%v err=%v evidence=%+v", i, ids, err, m.RuntimeCacheEvidence())
		}
	}
	transitions, err := backing.ListResidencyTransitions(ctx, 0)
	if err != nil || len(transitions) != 1 || adapter.calls != 1 {
		t.Fatalf("transitions=%v calls=%d err=%v", transitions, adapter.calls, err)
	}
	evidence := m.RuntimeCacheEvidence()[0]
	if evidence["reclaims_skipped"] != uint64(10) || evidence["reclaims_issued"] != uint64(1) {
		t.Fatalf("evidence=%+v", evidence)
	}
}

func TestRuntimeCacheEvidenceGapsReclaim(t *testing.T) {
	for _, gap := range []string{"telemetry_missing", "snapshot_stale", "sample_stale", "first_receive_stale", "cached_scan_expired", "card_sample_missing", "pid_changed", "sample_time_missing"} {
		t.Run(gap, func(t *testing.T) {
			ctx := context.Background()
			backing := store.NewMemoryStore()
			m := NewManager(quietLogger(), backing, time.Minute)
			adapter := &progressReclaimer{admissionLifecycleAdapter: newAdmissionLifecycleAdapter("comfy")}
			m.RegisterAdapter(adapter)
			target := Target{ID: "comfy", Adapter: "comfy", NodeID: "n", AcceleratorID: "gpu0", Enabled: true, RuntimeProtocol: managedComfyProtocol, CapabilityVersion: "managed-comfy-v1", CapabilityRevision: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true}
			m.RegisterTarget(target)
			target = m.targetByID(target.ID)
			row := RuntimeVRAMObservation{TargetID: target.ID, AcceleratorID: target.AcceleratorID, PID: 232, VRAMUsedMB: 182, SampledAt: time.Now().UTC()}
			m.ObserveRuntimeVRAM(target.NodeID, []RuntimeVRAMObservation{row})
			reclaim := func(id string) *domain.ResidencyTransition {
				t.Helper()
				w := &domain.Workload{Request: domain.WorkloadRequest{ID: id, OwnerID: "home"}}
				tr, err := m.transitionRuntimeCache(ctx, adapter, target, w, &domain.AcceleratorLease{AcceleratorID: target.AcceleratorID, WorkloadID: id, FencingToken: 1}, "cross_adapter_reclaim")
				if err != nil {
					t.Fatal(err)
				}
				return tr
			}
			if reclaim("initial") == nil || !m.runtimeCacheCold(target) {
				t.Fatal("initial reclaim did not establish cold evidence")
			}
			now := time.Now().UTC()
			snapshot := runtimeVRAMSnapshot{at: now, cadence: 10 * time.Second, processes: []RuntimeVRAMObservation{row}}
			reason := gap
			switch gap {
			case "telemetry_missing":
				m.progress.runtimeVRAM.Delete(target.NodeID)
			case "snapshot_stale":
				snapshot.at = now.Add(-m.leaseTTL)
			case "sample_stale":
				snapshot.processes[0].SampledAt = now.Add(-m.leaseTTL)
				reason += ":gpu0"
			case "first_receive_stale":
				snapshot.processes[0].SampledAt = now.Add(-3 * snapshot.cadence)
				m.progress.runtimeVRAM.Store(target.NodeID, runtimeVRAMSnapshot{at: now.Add(-snapshot.cadence)})
				m.observeRuntimeVRAM(target.NodeID, snapshot.processes, now)
				reason = "sample_stale:gpu0"
			case "cached_scan_expired":
				snapshot.processes[0].SampledAt = now.Add(-3 * snapshot.cadence)
				snapshot.receipts = map[runtimeVRAMProcess]runtimeVRAMReceipt{{target.ID, "gpu0", 232}: {sampled: snapshot.processes[0].SampledAt, received: now.Add(-2 * snapshot.cadence)}}
				// A new telemetry packet replaying this scan must not renew its receipt.
				m.progress.runtimeVRAM.Store(target.NodeID, snapshot)
				m.observeRuntimeVRAM(target.NodeID, snapshot.processes, now.Add(time.Second))
				reason = "sample_stale:gpu0"
			case "card_sample_missing":
				snapshot.processes[0].AcceleratorID = "gpu2" // extra process card cannot satisfy the owned card
				reason += ":gpu0"
			case "pid_changed":
				snapshot.processes[0].PID++
				reason += ":gpu0"
			case "sample_time_missing":
				snapshot.processes[0].SampledAt = time.Time{}
				reason += ":gpu0"
			}
			if gap != "telemetry_missing" && gap != "cached_scan_expired" && gap != "first_receive_stale" {
				m.progress.runtimeVRAM.Store(target.NodeID, snapshot)
			}
			if m.runtimeCacheCold(target) {
				t.Fatalf("%s inherited cold evidence", gap)
			}
			if reclaim("gap") == nil {
				t.Fatalf("%s skipped conservative reclaim", gap)
			}
			evidence := m.RuntimeCacheEvidence()[0]
			if adapter.calls != 2 || evidence["reclaims_issued"] != uint64(2) || evidence["reclaims_skipped"] != uint64(0) || evidence["last_issue_reason"] != reason {
				t.Fatalf("calls=%d evidence=%+v", adapter.calls, evidence)
			}
		})
	}
}

func TestRuntimeCacheLifecycleAndProgressUseSharedGuard(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Minute)
	adapter := &runtimeCacheLifecycleAdapter{progressReclaimer: progressReclaimer{admissionLifecycleAdapter: newAdmissionLifecycleAdapter("comfy")}}
	m.RegisterAdapter(adapter)
	target := Target{ID: "comfy", Adapter: "comfy", NodeID: "n", AcceleratorID: "gpu0", Enabled: true, RuntimeProtocol: managedComfyProtocol, CapabilityVersion: "managed-comfy-v1", CapabilityRevision: domain.CapabilityContractVersion, SupportsAcceleratorReclaim: true, SupportsModelLifecycle: true, Models: []string{"runtime-cache"}, ResidentModels: []string{"runtime-cache"}}
	m.RegisterTarget(target)
	target = m.targetByID(target.ID)
	sample := RuntimeVRAMObservation{TargetID: target.ID, AcceleratorID: target.AcceleratorID, PID: 232, VRAMUsedMB: 182, SampledAt: time.Now().UTC()}
	m.ObserveRuntimeVRAM(target.NodeID, []RuntimeVRAMObservation{sample})
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "gemma", OwnerID: "home"}}
	lease := &domain.AcceleratorLease{AcceleratorID: target.AcceleratorID, WorkloadID: w.Request.ID, FencingToken: 1}
	tr, err := m.transitionRuntimeCache(ctx, adapter, target, w, lease, "cross_adapter_reclaim")
	if err != nil || tr == nil || adapter.calls != 1 {
		t.Fatalf("initial lifecycle reclaim: %+v %v calls=%d", tr, err, adapter.calls)
	}
	for _, reason := range []string{"cross_adapter_reclaim", "progress_reclaim", "operator_node_drain", "idle_timeout"} {
		tr, err = m.transitionModel(ctx, adapter, target, "runtime-cache", domain.ResidencyColdDisk, reason, w.Request.OwnerID, w.Request.ID, reason, lease)
		if tr != nil || err != nil {
			t.Fatalf("cold lifecycle %s: %+v %v", reason, tr, err)
		}
	}
	// A hot generic lifecycle call keeps its own canonical key and store/lease
	// handling, but establishes exactly the same cold evidence on success.
	m.noteRuntimeCacheWork(target)
	tr, err = m.transitionModel(ctx, adapter, target, "runtime-cache", domain.ResidencyColdDisk, "cross_adapter_reclaim", w.Request.OwnerID, w.Request.ID, "generic-key", nil)
	if err != nil || tr == nil || tr.IdempotencyKey != "generic-key" || adapter.unloads != 1 {
		t.Fatalf("generic reclaim: %+v %v unloads=%d", tr, err, adapter.unloads)
	}
	target = m.targetByID(target.ID)
	selected := Target{ID: "llm", Adapter: "llamacpp", NodeID: "n", AcceleratorID: "gpu0", Enabled: true}
	m.SetNodeStore(backing)
	if _, err := backing.UpsertNode(ctx, &domain.Node{ID: mustNodeID(target), Accelerators: []domain.Accelerator{{ID: target.AcceleratorID}}}); err != nil {
		t.Fatal(err)
	}
	if err := m.progressReclaim(ctx, selected, w); err != nil {
		t.Fatal(err)
	}
	evidence := m.RuntimeCacheEvidence()[0]
	if adapter.calls != 1 || evidence["reclaims_skipped"] != uint64(5) || evidence["reclaims_issued"] != uint64(2) {
		t.Fatalf("calls=%d evidence=%+v", adapter.calls, evidence)
	}
	// Replacing the physical runtime revokes evidence but never its lifetime counters.
	target.RuntimeIdentity = "replacement"
	m.RegisterTarget(target)
	evidence = m.RuntimeCacheEvidence()[0]
	if evidence["cold"] != false || evidence["reclaims_skipped"] != uint64(5) || evidence["reclaims_issued"] != uint64(2) {
		t.Fatalf("replacement evidence=%+v", evidence)
	}
}

type runtimeCacheLifecycleAdapter struct{ progressReclaimer }

func (a *runtimeCacheLifecycleAdapter) ObserveResidencyExpected(_ context.Context, target Target, model string, to domain.ResidencyTier) (ResidencyObservation, error) {
	return ResidencyObservation{TargetID: target.ID, Model: model, Tier: to, RuntimeIdentity: residencyCapacityIdentity(target), FencingToken: 1}, nil
}

func TestRuntimeCacheDeliveryDelayRequiresMeasuredCadence(t *testing.T) {
	now := time.Now().UTC()
	row := RuntimeVRAMObservation{TargetID: "comfy", AcceleratorID: "gpu0", PID: 232, SampledAt: now.Add(-10 * time.Second)}
	snapshot := runtimeVRAMSnapshot{receipts: map[runtimeVRAMProcess]runtimeVRAMReceipt{{row.TargetID, row.AcceleratorID, row.PID}: {sampled: row.SampledAt, received: now}}}
	if got := snapshot.sampleFreshness(row, time.Minute); got != time.Minute {
		t.Fatalf("unknown cadence extended freshness to %s", got)
	}
	snapshot.cadence = 10 * time.Second
	if got := snapshot.sampleFreshness(row, snapshot.cadence); got != snapshot.cadence+now.Sub(row.SampledAt) {
		t.Fatalf("measured delivery delay not accounted for: %s", got)
	}
}
