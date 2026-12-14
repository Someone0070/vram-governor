package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func instanceTestResolved(n int) domain.ResolvedInstance {
	s := domain.InstanceSpec{NodeID: "n", ModelID: "m", ModelPath: "/m.gguf", Context: 4096, Slots: 1, MaxRequestTokens: 4096, CacheTypeK: "f16", CacheTypeV: "f16", FlashAttention: "on"}
	free := map[string]float64{}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n-gpu%d", i)
		s.Cards = append(s.Cards, id)
		s.Devices = append(s.Devices, fmt.Sprintf("CUDA%d", i))
		s.TensorSplit = append(s.TensorSplit, 1)
		free[id] = 20000
	}
	return domain.ResolvedInstance{Spec: s, Identity: capability.Identity{GGUF: capability.File{Path: s.ModelPath, Size: 123, MTimeNS: 1}}, FreeMiB: free}
}
func TestInstanceCapabilityRejectsUnfitUnlessForced(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	resolved := instanceTestResolved(5)
	o := capability.LoadObservation{Model: "m", Identity: resolved.Identity, Cards: resolved.Spec.Cards, Config: resolved.Spec.CapabilityConfig(), Outcome: "loaded", Buffers: map[string]capability.Buffers{}}
	for _, id := range o.Cards {
		o.Buffers[id] = capability.Buffers{Model: 1000, KV: 4096}
		resolved.FreeMiB[id] = 100
	}
	if err := backing.AppendCapability(ctx, capability.Record{ID: "load", At: time.Now(), Kind: "load", Load: &o}); err != nil {
		t.Fatal(err)
	}
	_, err := m.CreateInstance(ctx, resolved, false)
	var fit *InstanceFitError
	if !errors.As(err, &fit) || !fit.Prediction.Known || fit.Prediction.Fits {
		t.Fatalf("unfit accepted: %v", err)
	}
	v, err := m.CreateInstance(ctx, resolved, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range resolved.Spec.Cards {
		m.mu.RLock()
		reason := m.instanceTargetBlockerLocked(Target{ID: "router", AcceleratorID: id})
		m.mu.RUnlock()
		if reason == "" {
			t.Fatalf("%s was not fenced", id)
		}
	}
	restarted := NewManager(quietLogger(), backing, time.Second)
	rows, _ := backing.ListInstances(ctx)
	restarted.setInstanceHolds(rows)
	restarted.mu.RLock()
	reason := restarted.instanceTargetBlockerLocked(Target{ID: "router", AcceleratorID: "n-gpu4"})
	restarted.mu.RUnlock()
	if reason == "" {
		t.Fatal("restart lost card fence")
	}
	if v.Spec.Hash() != resolved.Spec.Hash() {
		t.Fatal("stored spec changed")
	}
}
func TestInstanceUnknownAllowedAndRouterUnloadedBeforeStart(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	adapter := newAdmissionLifecycleAdapter("llamacpp")
	adapter.SetLoaded("old", true)
	m.RegisterAdapter(adapter)
	target := Target{ID: "n-router", NodeID: "n", Adapter: "llamacpp", AcceleratorID: "n-gpu0", CompanionAcceleratorIDs: []string{"n-gpu1", "n-gpu2", "n-gpu3", "n-gpu4"}, Models: []string{"old", "m"}, ResidentModels: []string{"old"}, Enabled: true, SupportsModelLifecycle: true}
	m.RegisterTarget(target)
	resolved := instanceTestResolved(5)
	v, err := m.CreateInstance(ctx, resolved, false)
	if err != nil {
		t.Fatal(err)
	}
	var starts atomic.Int32
	m.SetNodeControl(func(ctx context.Context, node, command string, args map[string]any, key string) (map[string]any, error) {
		if command != "start_instance" {
			return nil, fmt.Errorf("unexpected %s", command)
		}
		adapter.mu.Lock()
		unloaded := adapter.unloads > 0 && !adapter.loaded["old"]
		adapter.mu.Unlock()
		if !unloaded {
			t.Error("start preceded router unload")
		}
		m.mu.RLock()
		blocked := m.instanceTargetBlockerLocked(target)
		m.mu.RUnlock()
		if blocked == "" {
			t.Error("router was exposed during start")
		}
		starts.Add(1)
		var result map[string]any
		_ = instanceDecode(domain.InstanceReport{ID: v.ID, Generation: v.Generation, Spec: v.Spec, State: "starting", Port: 5555}, &result)
		return result, nil
	})
	m.placementMu.Lock()
	m.targetActive[target.ID] = 1
	m.placementMu.Unlock()
	if err = m.advanceInstance(ctx, v.ID); err != nil {
		t.Fatal(err)
	}
	if starts.Load() != 0 {
		t.Fatal("instance started beside running reservation")
	}
	m.placementMu.Lock()
	delete(m.targetActive, target.ID)
	m.placementMu.Unlock()
	if err = m.advanceInstance(ctx, v.ID); err != nil {
		t.Fatal(err)
	}
	if starts.Load() != 1 {
		t.Fatal("instance was not started")
	}
}
func TestInstanceUsesNormalAdmissionAndDrain(t *testing.T) {
	for _, count := range []int{1, 5} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var served atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				served.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{"id": "instance-result", "choices": []any{map[string]any{"message": map[string]string{"role": "assistant", "content": "ok"}}}, "usage": map[string]int{"prompt_tokens": 8, "completion_tokens": 1}})
			}))
			defer backend.Close()
			backing := store.NewMemoryStore()
			m := NewManager(quietLogger(), backing, time.Second)
			m.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", backend.Client()))
			resolved := instanceTestResolved(count)
			v, err := backing.CreateInstance(ctx, resolved.Spec)
			if err != nil {
				t.Fatal(err)
			}
			v.State = "ready"
			if err = backing.UpdateInstance(ctx, v, v.Revision); err != nil {
				t.Fatal(err)
			}
			m.setInstanceHolds([]*domain.ModelInstance{v})
			m.RegisterTarget(Target{ID: v.TargetID, NodeID: "n", Adapter: "llamacpp", AcceleratorID: resolved.Spec.Cards[0], CompanionAcceleratorIDs: resolved.Spec.Cards[1:], Endpoint: backend.URL, Models: []string{"m"}, ResidentModels: []string{"m"}, ContextLimit: 4096, Slots: 1, CapacityVerified: true, Enabled: true, ModelPools: map[string]ModelPool{"m": {PoolTokens: 4096, Slots: 1, MaxRequestTokens: 4096}}})
			m.Start(ctx)
			defer m.Close()
			w, _, err := m.Submit(ctx, domain.WorkloadRequest{OwnerID: "owner", Adapter: "llamacpp", Payload: json.RawMessage("{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}]}"), Bounds: domain.WorkloadBounds{ContextTokens: 32, MaxOutput: 8}})
			if err != nil {
				t.Fatal(err)
			}
			waitCtx, done := context.WithTimeout(ctx, 3*time.Second)
			defer done()
			finished, err := m.Wait(waitCtx, w.Request.ID)
			if err != nil {
				t.Fatal(err)
			}
			if finished.Status != domain.WorkloadSucceeded || served.Load() != 1 || finished.Plan.TargetID != v.TargetID {
				t.Fatalf("normal admission failed: %+v, served=%d", finished, served.Load())
			}
			if _, err = m.StopInstance(ctx, v.ID); err != nil {
				t.Fatal(err)
			}
			m.mu.RLock()
			reason := m.instanceTargetBlockerLocked(m.targets[v.TargetID])
			m.mu.RUnlock()
			if reason == "" {
				t.Fatal("draining target still admitted work")
			}
		})
	}
}
func TestProbeKilledInOneAdmissionPass(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	resolved := instanceTestResolved(5)
	resolved.Spec.Probe = true
	v, err := backing.CreateInstance(ctx, resolved.Spec)
	if err != nil {
		t.Fatal(err)
	}
	v.State = "ready"
	if err = backing.UpdateInstance(ctx, v, v.Revision); err != nil {
		t.Fatal(err)
	}
	m.RegisterTarget(Target{ID: "router", NodeID: "n", Adapter: "llamacpp", AcceleratorID: "n-gpu4", Models: []string{"other"}, Enabled: true})
	var stops atomic.Int32
	m.SetNodeControl(func(ctx context.Context, node, command string, args map[string]any, key string) (map[string]any, error) {
		if command != "stop_instance" || args["instance_id"] != v.ID {
			t.Fatalf("unexpected command %s", command)
		}
		stops.Add(1)
		return map[string]any{"state": "stopped"}, nil
	})
	if _, err := m.claimProbeCards(ctx, v); err != nil {
		t.Fatal(err)
	}
	m.tryAdmit(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "urgent", Adapter: "llamacpp", Payload: json.RawMessage("{\"model\":\"other\"}")}})
	for _, card := range v.Spec.Cards {
		lease, ok, err := backing.AcquireAcceleratorLease(ctx, card, "urgent", time.Second)
		if err != nil || !ok {
			t.Fatalf("probe retained lease for %s: %+v %v", card, lease, err)
		}
	}
	latest, _ := backing.GetInstance(ctx, v.ID)
	if stops.Load() != 1 || latest.State != "stopped" {
		t.Fatalf("probe survived admission pass: %+v stops=%d", latest, stops.Load())
	}
}
func TestMeasuredProbeGapUsesTwentyRecentIdleGaps(t *testing.T) {
	at := time.Now().Add(-time.Hour)
	rows := []*domain.Workload{}
	for i := 0; i < 21; i++ {
		start := at.Add(time.Duration(i) * 7 * time.Second)
		end := start.Add(2 * time.Second)
		rows = append(rows, &domain.Workload{Decision: domain.AdmissionDecision{TargetID: "t"}, StartedAt: &start, FinishedAt: &end, UpdatedAt: end})
	}
	gap, _ := measuredProbeGap(rows[:20], "n", map[string]string{"t": "n"})
	if gap != time.Minute {
		t.Fatal(gap)
	}
	gap, _ = measuredProbeGap(rows, "n", map[string]string{"t": "n"})
	if gap != 5*time.Second {
		t.Fatal(gap)
	}
}

func TestInstanceReportsIgnoreOlderAgentRevision(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	resolved := instanceTestResolved(1)
	v, err := backing.CreateInstance(ctx, resolved.Spec)
	if err != nil {
		t.Fatal(err)
	}
	report := domain.InstanceReport{ID: v.ID, Generation: v.Generation, Spec: v.Spec, Revision: 4, State: "ready", Port: 123}
	if err = m.ObserveInstances(ctx, "n", []domain.InstanceReport{report}); err != nil {
		t.Fatal(err)
	}
	report.Revision = 3
	report.State = "starting"
	if err = m.ObserveInstances(ctx, "n", []domain.InstanceReport{report}); err != nil {
		t.Fatal(err)
	}
	latest, _ := backing.GetInstance(ctx, v.ID)
	if latest.State != "ready" || latest.AgentRevision != 4 {
		t.Fatalf("stale report won: %+v", latest)
	}
	report.Spec.Context++
	if m.ObserveInstances(ctx, "n", []domain.InstanceReport{report}) == nil {
		t.Fatal("changed spec accepted")
	}
}

func TestProbeCardSetsOneAndFiveCards(t *testing.T) {
	for _, n := range []int{1, 5} {
		cards := []string{}
		for i := 0; i < n; i++ {
			cards = append(cards, fmt.Sprintf("n-gpu%d", i))
		}
		sets := probeCardSets(cards)
		if len(sets) != (1<<n)-1 {
			t.Fatalf("%d cards: %d subsets", n, len(sets))
		}
		seen := map[string]bool{}
		for _, s := range sets {
			k := capability.CardKey(s)
			if seen[k] {
				t.Fatal("duplicate subset")
			}
			seen[k] = true
		}
	}
}

func TestProbeRestartReleasesPersistedLeases(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	resolved := instanceTestResolved(5)
	resolved.Spec.Probe = true
	v, err := backing.CreateInstance(ctx, resolved.Spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, card := range v.Spec.Cards {
		if _, ok, err := backing.AcquireAcceleratorLease(ctx, card, "probe:"+v.ID, time.Minute); err != nil || !ok {
			t.Fatal(err)
		}
	}
	restarted := NewManager(quietLogger(), backing, time.Second)
	restarted.SetNodeControl(func(context.Context, string, string, map[string]any, string) (map[string]any, error) {
		return map[string]any{"state": "stopped"}, nil
	})
	if err = restarted.preemptProbes(ctx, &domain.Workload{Request: domain.WorkloadRequest{Adapter: "llamacpp", Payload: json.RawMessage("{\"model\":\"m\"}")}}); err != nil {
		t.Fatal(err)
	}
	for _, card := range v.Spec.Cards {
		if _, ok, err := backing.AcquireAcceleratorLease(ctx, card, "urgent", time.Second); err != nil || !ok {
			t.Fatalf("persisted probe lease blocked %s: %v", card, err)
		}
	}
}
func TestInstanceReadyReleasesPersistedStartLeases(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	resolved := instanceTestResolved(5)
	v, err := backing.CreateInstance(ctx, resolved.Spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, card := range v.Spec.Cards {
		if _, ok, err := backing.AcquireAcceleratorLease(ctx, card, "instance-start:"+v.ID, time.Minute); err != nil || !ok {
			t.Fatal(err)
		}
	}
	restarted := NewManager(quietLogger(), backing, time.Second)
	if err = restarted.ObserveInstances(ctx, v.NodeID, []domain.InstanceReport{{ID: v.ID, Generation: v.Generation, Spec: v.Spec, State: "ready", Revision: 5}}); err != nil {
		t.Fatal(err)
	}
	for _, card := range v.Spec.Cards {
		if _, ok, err := backing.AcquireAcceleratorLease(ctx, card, "real-job", time.Second); err != nil || !ok {
			t.Fatalf("persisted instance-start lease blocked %s: %v", card, err)
		}
	}
}

func TestProbeKeepsMeasuredSplitWhileChangingCapacity(t *testing.T) {
	r := instanceTestResolved(5)
	previous := r.Spec.CapabilityConfig()
	r.Spec.TensorSplit = []float64{1001, 1002, 1000, 1000, 1000}
	row := capability.LoadObservation{NodeID: r.Spec.NodeID, Model: r.Spec.ModelID, Source: "instance", Config: previous}
	stable := stableProbeSplit(r.Spec, []capability.LoadObservation{row})
	if stable.CapabilityConfig().FlagKey() != previous.FlagKey() {
		t.Fatal("telemetry noise discarded measured split")
	}
	r.Spec.MTP = true
	different := stableProbeSplit(r.Spec, []capability.LoadObservation{row})
	if different.TensorSplit[0] != 1001 {
		t.Fatal("incompatible flags reused a split")
	}
}

// PostgreSQL returns command args as plain JSON; the args sent must already
// be in that form or the replay check rejects the command it just stored.
func TestInstanceCommandArgsSurviveStoreRoundTrip(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	var sent map[string]any
	m.SetNodeControl(func(_ context.Context, _ string, _ string, args map[string]any, _ string) (map[string]any, error) {
		sent = args
		return map[string]any{}, nil
	})
	spec := domain.InstanceSpec{NodeID: "n", ModelID: "m", Cards: []string{"n-gpu0"}, Context: 4096, Slots: 1}
	if _, err := m.instanceCommand(context.Background(), "n", "resolve_instance", map[string]any{"spec": spec}, "k"); err != nil {
		t.Fatal(err)
	}
	first, _ := json.Marshal(sent)
	var stored map[string]any
	_ = json.Unmarshal(first, &stored)
	again, _ := json.Marshal(stored)
	if string(first) != string(again) {
		t.Fatalf("args change across a store round trip:\n%s\n%s", first, again)
	}
}
