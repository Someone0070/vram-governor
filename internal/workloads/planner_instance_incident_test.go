package workloads

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func incidentInstanceFixture(t *testing.T, overlap, fail bool) (*Manager, *store.MemoryStore, planner.Snapshot, store.PlannerDecision, *int) {
	t.Helper()
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	t.Cleanup(m.Close)
	adapter := newPlannerAdapter()
	m.RegisterAdapter(adapter)
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	model := "gemma-4-31b-it"
	r := instanceTestResolved(3)
	r.Spec.ModelID, r.Spec.Context, r.Spec.Slots, r.Spec.MaxRequestTokens = model, 65536, 12, 65536
	sourceCards := []string{"n-gpu3", "n-gpu4"}
	if overlap {
		sourceCards = r.Spec.Cards[:2]
	}
	source := planner.Placement{ID: "cmp170-llm-split", NodeID: "n", Model: model, Cards: sourceCards, Slots: 4, Context: 65536, MaxContext: 65536, DecodeTPS: 10.025, PromptTPS: 1000, LoadSeconds: 1, UnloadSeconds: 1, ParkSeconds: 1, ResumeSeconds: 1, Decode: capability.Measure([]float64{10.025, 10.025}), Prompt: capability.Measure([]float64{1000, 1000}), Rates: map[int]planner.RateDistribution{4: {Decode: capability.Measure([]float64{40.1, 40.1}), Prompt: capability.Measure([]float64{4000, 4000})}}}
	destination := source
	destination.ID, destination.Cards, destination.Slots = "n-instance-gemma", r.Spec.Cards, 12
	destination.Config = r.Spec.CapabilityConfig()
	destination.DecodeTPS = 67.3 / 12
	destination.Decode = capability.Measure([]float64{67.3 / 12, 67.3 / 12})
	destination.Rates = map[int]planner.RateDistribution{1: {Decode: destination.Decode, Prompt: source.Prompt}, 12: {Decode: capability.Measure([]float64{67.3, 67.3}), Prompt: capability.Measure([]float64{12000, 12000})}}
	m.RegisterTarget(Target{ID: source.ID, NodeID: "n", Adapter: "llamacpp", AcceleratorID: sourceCards[0], CompanionAcceleratorIDs: sourceCards[1:], Models: []string{model}, ResidentModels: []string{model}, Enabled: true, SupportsModelLifecycle: true, ModelPools: map[string]ModelPool{model: {Slots: 4, PoolTokens: 65536, MaxRequestTokens: 65536}}})
	adapter.resident[source.ID+"/"+model] = true
	s := planner.Snapshot{Objective: planner.Throughput, Placements: []planner.Placement{source}, Candidates: []planner.Placement{source, destination}, Nodes: []planner.Node{{ID: "n", Cards: []planner.Card{{ID: "n-gpu0", TotalMiB: 24000}, {ID: "n-gpu1", TotalMiB: 24000}, {ID: "n-gpu2", TotalMiB: 48000}, {ID: "n-gpu3", TotalMiB: 24000}, {ID: "n-gpu4", TotalMiB: 24000}}}}}
	for i := 0; i < 68; i++ {
		j := planner.Job{ID: fmt.Sprint(i), Model: model, Context: 3463, OutputTokens: 1000, PromptTokens: 100}
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: j.ID, Adapter: "llamacpp"}, Status: domain.WorkloadQueued}
		if i < 4 {
			j.Running = true
			j.PlacementID = source.ID
			w.Status = domain.WorkloadRunning
			w.Decision.TargetID = source.ID
		}
		if _, _, err := b.CreateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
		s.Jobs = append(s.Jobs, j)
	}
	starts := new(int)
	m.SetNodeControl(func(ctx context.Context, node, command string, args map[string]any, key string) (map[string]any, error) {
		result := map[string]any{}
		switch command {
		case "resolve_instance":
			if err := instanceDecode(r, &result); err != nil {
				return nil, err
			}
			return result, nil
		case "start_instance":
			*starts++
			if fail {
				return nil, fmt.Errorf("%w: llama-server allocation failed on n-gpu2", ErrNodeCommandFailed)
			}
			spec := domain.InstanceSpec{}
			if err := instanceDecode(args["spec"], &spec); err != nil {
				return nil, err
			}
			report := domain.InstanceReport{ID: args["instance_id"].(string), Spec: spec, Generation: uint64(args["generation"].(float64)), State: "ready", Port: 5555, Revision: 1}
			if err := instanceDecode(report, &result); err != nil {
				return nil, err
			}
			return result, nil
		case "stop_instance":
			return result, nil
		default:
			return nil, fmt.Errorf("unexpected command %s", command)
		}
	})
	keep := planner.Keep(s)
	trial := s
	trial.Placements = []planner.Placement{destination}
	trial.Candidates = trial.Placements
	plan := planner.Keep(trial)
	plan.Actions = []planner.Action{{Kind: "park-and-move", Model: model, From: source.ID, To: destination.ID}}
	if plan.Makespan >= keep.Makespan {
		t.Fatalf("benchmark predicts no improvement: %g >= %g", plan.Makespan, keep.Makespan)
	}
	d := store.PlannerDecision{ID: "incident", At: time.Now(), Plan: plan, KeepMakespan: keep.Makespan, PredictedMakespan: plan.Makespan}
	return m, b, s, d, starts
}
func TestInstanceStartFailureDoesNotDrainAndDoesNotLoop(t *testing.T) {
	for _, overlap := range []bool{false, true} {
		t.Run(fmt.Sprint(overlap), func(t *testing.T) {
			ctx := context.Background()
			m, b, s, d, starts := incidentInstanceFixture(t, overlap, true)
			if err := m.acceptPlannerDecision(ctx, b, d, s); err != nil {
				t.Fatal(err)
			}
			actions, _ := b.ListPlannerActions(ctx, true, 0)
			if len(actions) != 1 || actions[0].Steps[0].Kind != "load" || actions[0].Steps[0].Mechanism != "instance" {
				t.Fatalf("not start-first: %+v", actions)
			}
			source := m.targetByID(s.Placements[0].ID)
			if m.plannerAdmissionBlocked(source, d.Plan.Holds[0].Placement.Model) {
				t.Fatal("source drained before destination start")
			}
			result := advancePlannerTest(t, m, b)
			want := "allocation failed"
			if overlap {
				want = "still holds destination cards"
			}
			if result.State != "rolled_back" || !strings.Contains(result.Error, want) {
				t.Fatalf("missing concrete failure: %+v", result)
			}
			for i := 0; i < 4; i++ {
				w, _ := b.GetWorkload(ctx, fmt.Sprint(i))
				if w.Status != domain.WorkloadRunning {
					t.Fatal("source job disrupted", w)
				}
			}
			for i := 0; i < 4; i++ {
				filtered := m.filterPlannerCandidates(s)
				for _, p := range filtered.Candidates {
					if p.ID == d.Plan.Holds[0].Placement.ID {
						t.Fatal("backoff consumed on pass", i)
					}
				}
				d.ID = fmt.Sprint(i)
				if err := m.acceptPlannerDecision(ctx, b, d, s); err != nil {
					t.Fatal(err)
				}
			}
			rows, _ := b.ListPlannerActions(ctx, false, 0)
			if len(rows) != 1 {
				t.Fatal("failure loop", rows)
			}
			if (!overlap && *starts != 1) || (overlap && *starts != 0) {
				t.Fatal("unexpected start count", *starts)
			}
			view, err := m.PlannerStatus(ctx)
			if err != nil || len(view["last_actions"].([]store.PlannerAction)) != 1 {
				t.Fatal("failure missing from admin status", view, err)
			}
			restored := NewManager(quietLogger(), b, time.Second)
			defer restored.Close()
			for _, target := range m.Targets() {
				restored.RegisterTarget(target)
			}
			for _, p := range restored.filterPlannerCandidates(s).Candidates {
				if p.ID == d.Plan.Holds[0].Placement.ID {
					t.Fatal("restart lost backoff")
				}
			}
			changed := s
			changed.Candidates = append([]planner.Placement(nil), s.Candidates...)
			changed.Candidates[1].ID = "different-enumeration-index"
			if got := len(restored.filterPlannerCandidates(changed).Candidates); got != 1 {
				t.Fatal("ID bypassed shape exclusion", got)
			}
			changed = s
			changed.Nodes = append([]planner.Node(nil), s.Nodes...)
			changed.Nodes[0].Cards = append([]planner.Card(nil), s.Nodes[0].Cards...)
			changed.Nodes[0].Cards[0].TotalMiB++
			found := false
			for _, p := range restored.filterPlannerCandidates(changed).Candidates {
				found = found || p.ID == d.Plan.Holds[0].Placement.ID
			}
			if !found {
				t.Fatal("physical allocation change did not clear backoff")
			}
		})
	}
}
func TestInstanceStartsBeforeSourceDrainAndMoveCompletes(t *testing.T) {
	ctx := context.Background()
	m, b, s, d, starts := incidentInstanceFixture(t, false, false)
	if err := m.acceptPlannerDecision(ctx, b, d, s); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := m.advancePlannerActions(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if *starts != 1 {
		t.Fatal("start_instance never issued", *starts)
	}
	rows, _ := b.ListInstances(ctx)
	if len(rows) != 1 || rows[0].State != "ready" {
		t.Fatal(rows)
	}
	source := m.targetByID(s.Placements[0].ID)
	if !m.plannerAdmissionBlocked(source, source.Models[0]) {
		t.Fatal("ready destination did not permit drain")
	}
	// Replay park acknowledgements without an external llama process.
	for i := 0; i < 4; i++ {
		w, _ := b.GetWorkload(ctx, fmt.Sprint(i))
		w.Status = domain.WorkloadWaiting
		if _, err := b.UpdateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	result := advancePlannerTest(t, m, b)
	if result.State != "succeeded" {
		t.Fatalf("move failed: %+v", result)
	}
	if !m.plannerResident(ctx, d.Plan.Holds[0].Placement) {
		t.Fatal("destination not resident")
	}
	if m.plannerResident(ctx, s.Placements[0]) {
		t.Fatal("source was not unloaded")
	}
	if d.PredictedMakespan >= d.KeepMakespan {
		t.Fatal("measured throughput did not improve")
	}
	// Replay the node advertisement and verify the newly usable concurrency,
	// not just the action cursor. Keep admitted mock runs alive for counting.
	p := d.Plan.Holds[0].Placement
	adapter := m.adapters["llamacpp"].(*plannerTestAdapter)
	m.RegisterAdapter(&plannerSteeringAdapter{adapter})
	adapter.resident[rows[0].TargetID+"/"+p.Model] = true
	m.RegisterTarget(Target{ID: rows[0].TargetID, NodeID: p.NodeID, Adapter: "llamacpp", AcceleratorID: p.Cards[0], CompanionAcceleratorIDs: p.Cards[1:], Models: []string{p.Model}, ResidentModels: []string{p.Model}, Enabled: true, SupportsModelLifecycle: true, ModelPools: map[string]ModelPool{p.Model: {Slots: p.Slots, PoolTokens: p.Context, MaxRequestTokens: p.Context, DecodeTPS: p.DecodeTPS, PromptTPS: p.PromptTPS}}})
	for i := 0; i < p.Slots; i++ {
		w, _ := b.GetWorkload(ctx, fmt.Sprint(i))
		w.Request.Payload = []byte(fmt.Sprintf(`{"model":%q}`, p.Model))
		if _, err := b.UpdateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
		w, _ = b.GetWorkload(ctx, w.Request.ID)
		m.tryAdmit(ctx, w)
		w, _ = b.GetWorkload(ctx, w.Request.ID)
		if w.Status != domain.WorkloadRunning || w.Decision.TargetID != rows[0].TargetID {
			t.Fatalf("destination slot %d not usable: %+v", i, w.Decision)
		}
	}
	if p.Slots <= source.ModelPools[p.Model].Slots || planner.RateEstimate(p, p.Slots, false).Mean <= planner.RateEstimate(s.Placements[0], 4, false).Mean {
		t.Fatal("move did not raise usable concurrency and measured aggregate throughput")
	}
}
