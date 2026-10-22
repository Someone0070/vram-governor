package workloads

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
	"vram-governor/internal/trace"
)

func plannerR13Fixture(t testing.TB) (*Manager, *store.MemoryStore) {
	t.Helper()
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	t.Cleanup(m.Close)
	cards := []string{"cmp170-gpu0", "cmp170-gpu1", "cmp170-gpu2"}
	n := &domain.Node{ID: "cmp170"}
	for _, id := range cards {
		n.Accelerators = append(n.Accelerators, domain.Accelerator{ID: id, VRAMTotalMB: 24000, VRAMFreeMB: 17810, VRAMUsedMB: 6190})
	}
	if _, err := backing.UpsertNode(ctx, n); err != nil {
		t.Fatal(err)
	}
	large, small := "qwen3.8-27b-q5_k_m", "glm-ocr"
	for _, v := range []struct {
		id, model string
		cards     []string
		rate      float64
	}{
		{"27b-three", large, cards, 100},
		{"27b-two", large, cards[:2], 80},
		{"27b-split", large, []string{cards[0], cards[2]}, 80},
		{"ocr-gpu1", small, cards[1:2], 80},
		{"ocr-gpu2", small, cards[2:], 80},
	} {
		resident := []string{}
		if v.id == "27b-three" {
			resident = []string{large}
		}
		target := Target{ID: v.id, NodeID: n.ID, Adapter: "llamacpp", AcceleratorID: v.cards[0], CompanionAcceleratorIDs: v.cards[1:], Models: []string{v.model}, ResidentModels: resident, Enabled: true, SupportsModelLifecycle: true, ModelPools: map[string]ModelPool{v.model: {Slots: 1, PoolTokens: 8192, MaxRequestTokens: 8192, DecodeTPS: v.rate, PromptTPS: 1000}}}
		target.StandaloneVRAMVerified = true
		target.StandaloneVRAMMB = 18000
		if v.model == small {
			target.StandaloneVRAMMB = 2300
		}
		m.RegisterTarget(target)
		load := capability.LoadObservation{TargetID: v.id, NodeID: n.ID, Model: v.model, Cards: v.cards, Outcome: "loaded", Tier: "disk", WallSeconds: 2, MemoryIncomplete: true}
		if err := backing.AppendCapability(ctx, capability.Record{ID: v.id, At: time.Now(), Kind: "load", Load: &load}); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			speed := capability.SpeedObservation{Model: v.model, TargetID: v.id, Concurrency: 1, DecodeTPS: v.rate, PromptTPS: 1000, Learned: true, Curve: true}
			if err := backing.AppendCapability(ctx, capability.Record{ID: fmt.Sprintf("%s-speed-%d", v.id, i), At: time.Now(), Kind: "speed", Speed: &speed}); err != nil {
				t.Fatal(err)
			}
		}
	}
	var processes []RuntimeVRAMObservation
	for i, id := range cards {
		target := Target{ID: fmt.Sprintf("cmp170-speech-gpu%d", i), Adapter: "speech", NodeID: n.ID, AcceleratorID: id, Models: []string{"whisper"}, ResidentModels: []string{"whisper"}, Enabled: true, Slots: 1, StandaloneVRAMMB: 190, StandaloneVRAMVerified: true}
		m.RegisterTarget(target)
		used := int64(190)
		if i == 0 {
			used = 150
		}
		processes = append(processes, RuntimeVRAMObservation{TargetID: target.ID, AcceleratorID: id, Model: "whisper", PID: 100 + i, VRAMUsedMB: used, SampledAt: time.Now().Add(-time.Millisecond)})
		processes = append(processes, RuntimeVRAMObservation{TargetID: "27b-three", AcceleratorID: id, Model: large, PID: 200, VRAMUsedMB: 6000, SampledAt: time.Now().Add(-time.Millisecond)})
	}
	m.RegisterTarget(Target{ID: "cmp170-comfy-ui", Adapter: "comfy", NodeID: n.ID, AcceleratorID: cards[0], Models: []string{"image"}, ResidentModels: []string{"image"}, Enabled: true, Slots: 1, StandaloneVRAMMB: 40, StandaloneVRAMVerified: true})
	processes = append(processes, RuntimeVRAMObservation{TargetID: "cmp170-comfy-ui", AcceleratorID: cards[0], Model: "image", PID: 300, VRAMUsedMB: 40, SampledAt: time.Now().Add(-time.Millisecond)})
	m.ObserveRuntimeVRAM(n.ID, processes)
	for _, v := range []struct {
		model         string
		count, output int
	}{{large, 16, 1000}, {small, 111, 100}} {
		for i := 0; i < v.count; i++ {
			w := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("%s-%d", v.model, i), Adapter: "llamacpp", Payload: json.RawMessage(fmt.Sprintf("{\"model\":%q,\"max_tokens\":%d}", v.model, v.output)), Bounds: domain.WorkloadBounds{MaxOutput: v.output}}, Status: domain.WorkloadWaiting, CreatedAt: time.Now().Add(-time.Minute)}
			if _, _, err := backing.CreateWorkload(ctx, w); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	return m, backing
}

func TestPlannerR13ProductionQueueAndExecutor(t *testing.T) {
	m, b := plannerR13Fixture(t)
	ctx := context.Background()
	s, err := m.PlannerSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s = m.plannerEligibleSnapshot(s)
	if len(s.Candidates) == 0 || len(s.Jobs) != 127 {
		t.Fatalf("candidates=%d jobs=%d", len(s.Candidates), len(s.Jobs))
	}
	have := map[string]bool{}
	for _, p := range s.Candidates {
		have[p.ID] = true
	}
	for _, id := range []string{"ocr-gpu1", "ocr-gpu2", "27b-two", "27b-split"} {
		if !have[id] {
			t.Fatal("missing route", id)
		}
	}
	for _, c := range s.Nodes[0].Cards {
		if c.ReservedMiB != 190 {
			t.Fatalf("background allocation %+v", c)
		}
	}
	for _, p := range s.Placements {
		if p.RuntimeClass != "" {
			t.Fatal("idle runtime remains an unload obligation", p)
		}
	}
	plan := planner.SearchWithBudget(s, 256)
	baseline := planner.Keep(s)
	if len(plan.Unplaced) > 0 || plan.Makespan >= baseline.Makespan {
		t.Fatalf("no combined throughput improvement: plan=%+v baseline=%+v", plan, baseline)
	}
	var small, large planner.Placement
	for _, h := range plan.Holds {
		if h.Placement.Model == "glm-ocr" {
			small = h.Placement
		}
		if h.Placement.Model == "qwen3.8-27b-q5_k_m" {
			large = h.Placement
		}
	}
	if len(small.Cards) != 1 || len(large.Cards) != 2 || cardsOverlap(small.Cards, large.Cards) {
		t.Fatalf("did not partition: small=%+v large=%+v", small, large)
	}
	a := newPlannerAdapter()
	a.resident["27b-three/qwen3.8-27b-q5_k_m"] = true
	m.RegisterAdapter(a)
	decision := store.PlannerDecision{ID: "r13-partition", At: time.Now(), Mode: "live", Plan: plan, KeepMakespan: baseline.Makespan, PredictedMakespan: plan.Makespan}
	if err := m.acceptPlannerDecision(ctx, b, decision, s); err != nil {
		t.Fatal(err)
	}
	actions, err := b.ListPlannerActions(ctx, true, 0)
	if err != nil || len(actions) != 1 {
		t.Fatalf("executor did not accept partition: %+v %v", actions, err)
	}
	for _, step := range actions[0].Steps {
		if step.Placement.RuntimeClass != "" {
			t.Fatal("executor tried to stop background runtime", step)
		}
	}
	result := advancePlannerTest(t, m, b)
	if result.State != "succeeded" {
		t.Fatalf("reclaim failed %+v events=%v", result, a.events)
	}
	if !containsString(a.events, "unload:27b-three") {
		t.Fatal("resident was not reclaimed", a.events)
	}
	if !a.resident[small.ID+"/glm-ocr"] || !a.resident[large.ID+"/qwen3.8-27b-q5_k_m"] {
		t.Fatalf("joint partition did not finish: events=%v", a.events)
	}
}

func TestPlannerR13BusySpeechAndRemovalStatus(t *testing.T) {
	m, _ := plannerR13Fixture(t)
	target := m.targetByID("cmp170-speech-gpu2")
	target.QueuePending = 1
	m.RegisterTarget(target)
	var logs bytes.Buffer
	m.log = slog.New(slog.NewTextHandler(&logs, nil))
	s, err := m.PlannerSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	filtered := m.plannerEligibleSnapshot(s)
	for _, p := range filtered.Candidates {
		if p.ID == "ocr-gpu2" || p.ID == "27b-three" || p.ID == "27b-split" {
			t.Fatal("busy speech card was lent", p)
		}
	}
	status, err := m.PlannerStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	removed := status["removed"].([]removedPlannerCandidate)
	found := false
	for _, r := range removed {
		if r.ID == "ocr-gpu2" && strings.Contains(r.Reason, "active or queued demand") {
			found = true
		}
	}
	if !found || status["candidates_total"].(int) <= status["candidates_eligible"].(int) {
		t.Fatal("missing candidate diagnostics", status)
	}
	first := logs.String()
	m.plannerEligibleSnapshot(s)
	if logs.String() != first {
		t.Fatal("unchanged filtering logged twice")
	}
	target.QueuePending = 0
	m.RegisterTarget(target)
	s, err = m.PlannerSnapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	have := false
	for _, p := range m.plannerEligibleSnapshot(s).Candidates {
		have = have || p.ID == "ocr-gpu2"
	}
	if !have {
		t.Fatal("empty speech queue did not release card")
	}
}

func TestPlannerR13EmptyCandidateReasons(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	if err := m.SetPlannerRuntime(context.Background(), "live", nil); err != nil {
		t.Fatal(err)
	}
	old := planner.Placement{ID: "speech", NodeID: "n", Model: "speech:*", RuntimeClass: "speech", Cards: []string{"g0"}}
	p := planner.Placement{ID: "ocr", NodeID: "n", Model: "glm-ocr", Cards: old.Cards}
	s := planner.Snapshot{Placements: []planner.Placement{old}, Candidates: []planner.Placement{p}, Jobs: []planner.Job{{ID: "queued", Model: old.Model, TargetID: old.ID}, {ID: "ocr-job", Model: p.Model}}}
	if len(m.plannerEligibleSnapshot(s).Candidates) != 0 {
		t.Fatal("busy runtime unprotected")
	}
	status := m.PlannerHealth()
	if status["candidates_total"] != 1 || status["candidates_eligible"] != 0 || len(status["removed"].([]removedPlannerCandidate)) != 1 {
		t.Fatal(status)
	}
}

// Mimic PostgreSQL's existing summary projection. Any full controller listing
// is a test failure, and body hydration is counted independently.
type r13SummaryStore struct {
	*store.MemoryStore
	summaries []*domain.Workload
	reads     int
}

func (s *r13SummaryStore) ListWorkloadRevisions(ctx context.Context, ids []string) ([]store.WorkloadRevision, error) {
	if ids != nil {
		return s.MemoryStore.ListWorkloadRevisions(ctx, ids)
	}
	var out []store.WorkloadRevision
	for _, w := range s.summaries {
		out = append(out, store.WorkloadRevision{ID: w.Request.ID, Revision: w.Revision})
	}
	return out, nil
}

func (s *r13SummaryStore) ListLatestWorkloadSummaries(context.Context, int) ([]*domain.Workload, error) {
	out := make([]*domain.Workload, 0, len(s.summaries))
	for _, row := range s.summaries {
		w := *row
		w.Request.Payload = nil
		out = append(out, &w)
	}
	return out, nil
}
func (s *r13SummaryStore) ListControllerWorkloads(context.Context) ([]*domain.Workload, error) {
	return nil, fmt.Errorf("full controller scan")
}
func (s *r13SummaryStore) GetWorkload(ctx context.Context, id string) (*domain.Workload, error) {
	s.reads++
	return s.MemoryStore.GetWorkload(ctx, id)
}

func r13PayloadFixture(tb testing.TB, count, size int) (*Manager, *r13SummaryStore) {
	tb.Helper()
	ctx := context.Background()
	b := &r13SummaryStore{MemoryStore: store.NewMemoryStore()}
	m := NewManager(quietLogger(), b, time.Second)
	tb.Cleanup(m.Close)
	payload := json.RawMessage(fmt.Sprintf("{\"model\":\"glm-ocr\",\"messages\":[{\"content\":[{\"text\":\"read image\"},{\"image_url\":{\"url\":\"data:image/png;base64,%s\"}}]}],\"max_tokens\":100}", strings.Repeat("A", size)))
	for i := 0; i < count; i++ {
		w, _, err := b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(i), Adapter: "llamacpp", Payload: payload}, Status: domain.WorkloadWaiting, CreatedAt: time.Now()})
		if err != nil {
			tb.Fatal(err)
		}
		b.summaries = append(b.summaries, w)
	}
	return m, b
}

func TestPlannerR13DerivedRecordsBoundedAndIdentical(t *testing.T) {
	m, b := r13PayloadFixture(t, 3, 1<<20)
	ctx := context.Background()
	_, facts, err := m.controllerFacts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range b.summaries {
		want := trace.FromRow(store.TraceRow{Workload: w})
		if !reflect.DeepEqual(facts[w.Request.ID], want) {
			t.Fatalf("cached record differs: got %+v want %+v", facts[w.Request.ID], want)
		}
	}
	reads := b.reads
	_, again, err := m.controllerFacts(ctx)
	if err != nil || !reflect.DeepEqual(facts, again) || b.reads != reads {
		t.Fatalf("cache miss %v %d", err, b.reads)
	}
	w := b.summaries[0]
	w.Status = domain.WorkloadRunning
	updated, err := b.UpdateWorkload(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	b.summaries[0] = updated
	m.planner.derived.at = time.Time{} // Next admission cadence.
	_, facts, err = m.controllerFacts(ctx)
	if err != nil || b.reads != reads+1 || facts[w.Request.ID].Status != domain.WorkloadRunning {
		t.Fatal("revision did not invalidate", err, b.reads, facts)
	}
	b.summaries = b.summaries[1:]
	m.planner.derived.at = time.Time{}
	if _, _, err = m.controllerFacts(ctx); err != nil {
		t.Fatal(err)
	}
	if len(m.planner.derived.rows) != len(b.summaries) {
		t.Fatal("cache exceeds active set")
	}
	b.summaries = nil
	m.planner.derived.at = time.Time{}
	if _, _, err = m.controllerFacts(ctx); err != nil {
		t.Fatal(err)
	}
	if len(m.planner.derived.rows) != 0 {
		t.Fatal("terminal records retained")
	}
}

func TestPlannerR13ImagePayloadsNotDecodedOnWarmPass(t *testing.T) {
	m, b := r13PayloadFixture(t, 100, 1<<20)
	ctx := context.Background()
	if _, err := m.PlannerSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	reads := b.reads
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < 3; i++ {
		if _, err := m.PlannerSnapshot(ctx); err != nil {
			t.Fatal(err)
		}
		if err := m.releaseIdleContestedInstancesLocked(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&after)
	if b.reads != reads {
		t.Fatalf("warm passes hydrated %d bodies", b.reads-reads)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= 100<<20 {
		t.Fatalf("warm scans allocated %d bytes, enough to decode the image queue", allocated)
	}
	t.Logf("3 snapshot + release scans: %d bytes; additional body reads=%d", after.TotalAlloc-before.TotalAlloc, b.reads-reads)
}

func BenchmarkPlannerR13ImagePayloadSnapshot(b *testing.B) {
	m, backing := r13PayloadFixture(b, 100, 1<<20)
	ctx := context.Background()
	if _, err := m.PlannerSnapshot(ctx); err != nil {
		b.Fatal(err)
	}
	reads := backing.reads
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := m.PlannerSnapshot(ctx); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if backing.reads != reads {
		b.Fatal("unchanged image bodies were decoded again")
	}
}

func TestPlannerR13IdleRuntimeMeasuredMemoryOnly(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	if err := m.SetPlannerRuntime(context.Background(), "live", nil); err != nil {
		t.Fatal(err)
	}
	old := planner.Placement{ID: "native", NodeID: "n", Model: "comfy:*", RuntimeClass: "comfy", ControlUnavailable: "native runtime cannot reclaim", Cards: []string{"g"}, VRAMMiB: map[string]float64{"g": 24000}}
	p := planner.Placement{ID: "ocr", NodeID: "n", Model: "glm-ocr", Cards: []string{"g"}, VRAMMiB: map[string]float64{"g": 2300}}
	snapshot := planner.Snapshot{Nodes: []planner.Node{{ID: "n", Cards: []planner.Card{{ID: "g", TotalMiB: 24000, FreeMiB: 24000}}}}, Placements: []planner.Placement{old}, Candidates: []planner.Placement{p}, Jobs: []planner.Job{{ID: "ocr", Model: p.Model}}}
	s := m.plannerEligibleSnapshot(snapshot)
	if len(s.Candidates) != 1 || len(s.Placements) != 0 || s.Nodes[0].Cards[0].ReservedMiB != 0 {
		t.Fatal("historical runtime memory blocked an empty card", s)
	}
	snapshot.Nodes[0].Cards[0].FreeMiB = 2000
	s = m.plannerEligibleSnapshot(snapshot)
	if len(s.Candidates) != 0 || s.Nodes[0].Cards[0].ReservedMiB != 22000 {
		t.Fatal("measured memory was ignored", s)
	}
	if !strings.Contains(m.planner.candidateStatus.Removed[0].Reason, "measured unreclaimable allocation") {
		t.Fatal(m.planner.candidateStatus)
	}
	snapshot.Jobs = append(snapshot.Jobs, planner.Job{ID: "comfy-work", Model: old.Model, TargetID: old.ID})
	snapshot.Nodes[0].Cards[0].FreeMiB = 24000
	if len(m.plannerEligibleSnapshot(snapshot).Candidates) != 0 {
		t.Fatal("new demand did not restore protection")
	}
}

func TestPlannerR13UnchangedBudgetStopRetriesSearch(t *testing.T) {
	m, _ := plannerFixture(t)
	defer m.Close()
	ctx := context.Background()
	if _, err := m.PlannerSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	budget := planner.BeginMeasuredPass(ctx, planner.Resources{MemoryBytes: 1, CPUShare: 1})
	if err := m.plannerPass(planner.WithPassBudget(ctx, budget)); err != nil {
		t.Fatal(err)
	}
	if m.planner.ramPlan.BudgetStop == "" || m.planner.lastDigest != "" || m.planner.passNoSearchReason == "" {
		t.Fatal("unfinished search lost stop evidence or suppressed retry", m.planner.ramPlan, m.planner.lastDigest)
	}
	at := m.planner.ramPlanAt
	budget = planner.BeginMeasuredPass(ctx, planner.HostResources())
	if err := m.plannerPass(planner.WithPassBudget(ctx, budget)); err != nil {
		t.Fatal(err)
	}
	if !m.planner.ramPlanAt.After(at) || m.planner.passEvaluations == 0 {
		t.Fatalf("unchanged snapshot did not resume search: %+v", m.PlannerHealth())
	}
}

// Runtime requirements and history shape are also revision-derived facts.
type r13RuntimeAdapter struct {
	*admissionLifecycleAdapter
	calls int
}

func (a *r13RuntimeAdapter) Requirements(_ context.Context, req domain.WorkloadRequest) (Requirements, error) {
	a.calls++
	var body struct{ Model string }
	if err := json.Unmarshal(req.Payload, &body); err != nil {
		return Requirements{}, err
	}
	return Requirements{Model: body.Model}, nil
}
func TestPlannerR13RuntimePayloadCachedAndQueuedDemandProtected(t *testing.T) {
	m, b := r13PayloadFixture(t, 1, 1<<20)
	ctx := context.Background()
	w := b.summaries[0]
	w.Request.Adapter = "speech"
	updated, err := b.UpdateWorkload(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	b.summaries[0] = updated
	a := &r13RuntimeAdapter{admissionLifecycleAdapter: newAdmissionLifecycleAdapter("speech")}
	m.RegisterAdapter(a)
	m.RegisterTarget(Target{ID: "speech", Adapter: "speech", NodeID: "n", AcceleratorID: "g", Models: []string{"glm-ocr"}, Enabled: true})
	for i := 0; i < 3; i++ {
		s, err := m.PlannerSnapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		protected := false
		for _, p := range s.Placements {
			protected = protected || p.ID == "speech"
		}
		if !protected {
			t.Fatal("queued runtime without a resident model lost protection")
		}
	}
	if a.calls != 1 || b.reads != 1 {
		t.Fatalf("runtime body rederived: requirements=%d reads=%d", a.calls, b.reads)
	}
}

func TestPlannerR13MetadataScanDoesNotHydrateBodies(t *testing.T) {
	m, b := r13PayloadFixture(t, 3, 1<<20)
	rows, err := m.controllerWorkloadSummaries(context.Background())
	if err != nil || len(rows) != 3 || b.reads != 0 {
		t.Fatalf("metadata scan hydrated bodies: rows=%d reads=%d err=%v", len(rows), b.reads, err)
	}
	for _, w := range rows {
		if len(w.Request.Payload) > 0 {
			t.Fatal("metadata scan included request payload")
		}
	}
}
