package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

type plannerTestAdapter struct {
	*admissionLifecycleAdapter
	stateMu    sync.Mutex
	resident   map[string]bool
	events     []string
	failTarget string
	entered    chan struct{}
	release    chan struct{}
}

func newPlannerAdapter() *plannerTestAdapter {
	return &plannerTestAdapter{admissionLifecycleAdapter: newAdmissionLifecycleAdapter("llamacpp"), resident: map[string]bool{}}
}
func (a *plannerTestAdapter) LoadModel(ctx context.Context, t Target, model string) error {
	if a.entered != nil {
		select {
		case a.entered <- struct{}{}:
		default:
		}
		select {
		case <-a.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	a.events = append(a.events, "load:"+t.ID)
	if a.failTarget == t.ID {
		return fmt.Errorf("injected load failure")
	}
	a.resident[t.ID+"/"+model] = true
	return nil
}
func (a *plannerTestAdapter) UnloadModel(_ context.Context, t Target, model string) error {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	a.events = append(a.events, "unload:"+t.ID)
	delete(a.resident, t.ID+"/"+model)
	return nil
}
func (a *plannerTestAdapter) ObserveResidency(_ context.Context, t Target, model string) (ResidencyObservation, error) {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()
	tier := domain.ResidencyColdDisk
	if a.resident[t.ID+"/"+model] {
		tier = domain.ResidencyHotVRAM
	}
	return ResidencyObservation{TargetID: t.ID, Model: model, RuntimeIdentity: residencyCapacityIdentity(t), Tier: tier, FencingToken: 1}, nil
}
func (a *plannerTestAdapter) ObserveResidencyExpected(ctx context.Context, t Target, model string, _ domain.ResidencyTier) (ResidencyObservation, error) {
	return a.ObserveResidency(ctx, t, model)
}
func plannerExecutorFixture(t *testing.T) (*Manager, *store.MemoryStore, *plannerTestAdapter) {
	t.Helper()
	m, b := plannerFixture(t)
	t.Cleanup(m.Close)
	a := newPlannerAdapter()
	a.resident["n-route2/27B"] = true
	m.RegisterAdapter(a)
	if err := m.SetPlannerRuntime(context.Background(), "live", nil); err != nil {
		t.Fatal(err)
	}
	return m, b, a
}
func advancePlannerTest(t *testing.T, m *Manager, b *store.MemoryStore) store.PlannerAction {
	t.Helper()
	ctx := context.Background()
	rows, err := b.ListPlannerActions(ctx, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 {
		t.Fatalf("planner did not persist an accepted action: mode=%s runtime=%+v health=%v", m.PlannerMode(), m.PlannerRuntime(), m.PlannerHealth())
	}
	actionID := rows[0].ID
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := m.advancePlannerActions(ctx); err != nil {
			t.Fatal(err)
		}
		rows, err = b.ListPlannerActions(ctx, false, 0)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, row := range rows {
			if row.ID != actionID {
				continue
			}
			found = true
			if row.FinishedAt != nil {
				return row
			}
			break
		}
		if !found {
			t.Fatalf("accepted planner action %q disappeared", actionID)
		}
		time.Sleep(time.Millisecond)
	}
	rows, _ = b.ListPlannerActions(ctx, true, 0)
	t.Fatalf("accepted planner action %q did not finish before deadline; pending=%+v", actionID, rows)
	return store.PlannerAction{}
}
func TestPlannerExecutes27BMoveAndAdmitsQueue(t *testing.T) {
	m, b, a := plannerExecutorFixture(t)
	ctx := context.Background()
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	result := advancePlannerTest(t, m, b)
	if result.State != "succeeded" {
		t.Fatalf("%+v", result)
	}
	if got := strings.Join(a.events, ","); got != "unload:n-route2,load:n-route3" {
		t.Fatal(got)
	}
	for i := 0; i < 7; i++ {
		w, _ := b.GetWorkload(ctx, fmt.Sprintf("job-%d", i))
		m.tryAdmit(ctx, w)
		w, _ = b.GetWorkload(ctx, w.Request.ID)
		if w.Status != domain.WorkloadRunning || w.Decision.TargetID != "n-route3" {
			t.Fatalf("job %d: status=%s decision=%+v", i, w.Status, w.Decision)
		}
	}
}
func TestPlannerFailingLoadRollsBack(t *testing.T) {
	m, b, a := plannerExecutorFixture(t)
	a.failTarget = "n-route3"
	if err := m.plannerPass(context.Background()); err != nil {
		t.Fatal(err)
	}
	result := advancePlannerTest(t, m, b)
	if result.State != "rolled_back" || result.Error == "" || !m.plannerResident(context.Background(), planner.Placement{ID: "n-route2", Model: "27B"}) {
		t.Fatalf("%+v events=%v", result, a.events)
	}
	if got := strings.Join(a.events, ","); got != "unload:n-route2,load:n-route3,load:n-route2" {
		t.Fatal(got)
	}
	rows, _ := b.ListWorkloads(context.Background())
	for _, w := range rows {
		if w.Status != domain.WorkloadWaiting {
			t.Fatalf("lost job: %+v", w)
		}
	}
	w, _ := b.GetWorkload(context.Background(), "job-0")
	m.tryAdmit(context.Background(), w)
	w, _ = b.GetWorkload(context.Background(), "job-0")
	if w.Status != domain.WorkloadRunning || w.Decision.TargetID != "n-route2" {
		t.Fatalf("rollback did not restore working admission: %+v", w.Decision)
	}
}
func TestPlannerKillSwitchDuringLoad(t *testing.T) {
	m, b, a := plannerExecutorFixture(t)
	ctx := context.Background()
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := m.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	a.entered = make(chan struct{}, 1)
	a.release = make(chan struct{})
	done := make(chan error, 1)
	go func() { _, err := m.advancePlannerActions(ctx); done <- err }()
	select {
	case <-a.entered:
	case <-time.After(time.Second):
		t.Fatal("load never entered")
	}
	if err := m.SetPlannerRuntime(ctx, "shadow", nil); err != nil {
		t.Fatal(err)
	}
	if m.plannerPreferred("27B") != "" || m.plannerAdmissionBlocked(m.targetByID("n-route2"), "27B") {
		t.Fatal("shadow did not restore admission immediately")
	}
	close(a.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	result := advancePlannerTest(t, m, b)
	if result.State != "succeeded" {
		t.Fatalf("%+v", result)
	}
	rows, _ := b.ListWorkloads(ctx)
	if len(rows) != 7 {
		t.Fatal("lost jobs")
	}
	for _, w := range rows {
		if w.Status == domain.WorkloadCancelled || w.Status == domain.WorkloadFailed {
			t.Fatalf("lost job %+v", w)
		}
	}
	saved, _ := b.GetPlannerRuntime(ctx)
	if saved.Mode != "shadow" {
		t.Fatal(saved)
	}
}
func TestPlannerRestartReconcilesCompletedStep(t *testing.T) {
	m, b, a := plannerExecutorFixture(t)
	ctx := context.Background()
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	pending, _ := b.ListPlannerActions(ctx, true, 0)
	if len(pending) == 0 {
		t.Fatalf("no action: health=%v plan=%+v", m.PlannerHealth(), m.planner.ramPlan)
	}
	before := pending[0]
	if _, err := m.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after the lifecycle commit but before cursor persistence.
	if err := b.SavePlannerAction(ctx, before); err != nil {
		t.Fatal(err)
	}
	restored := NewManager(quietLogger(), b, time.Second)
	defer restored.Close()
	restored.RegisterAdapter(a)
	for _, target := range m.Targets() {
		restored.RegisterTarget(target)
	}
	if err := restored.ConfigurePlanner("off"); err != nil {
		t.Fatal(err)
	}
	restored.restorePlannerActions(ctx)
	result := advancePlannerTest(t, restored, b)
	if result.State != "succeeded" || strings.Join(a.events, ",") != "unload:n-route2,load:n-route3" {
		t.Fatalf("%+v %v", result, a.events)
	}
}
func TestPlannerLiveModelsAndMeasuredMargin(t *testing.T) {
	m, b, _ := plannerExecutorFixture(t)
	ctx := context.Background()
	if err := m.SetPlannerRuntime(ctx, "live", []string{"other"}); err != nil {
		t.Fatal(err)
	}
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	pending, _ := b.ListPlannerActions(ctx, true, 0)
	if len(pending) != 0 {
		t.Fatalf("touched shadow model: %+v", pending)
	}
	for i := 0; i < 50; i++ {
		actual := 100.0
		// Scatter around the bias, not the bias itself, is the margin: half the
		// predictions 10% long and half 10% short of a common centre -> 10%.
		predicted := 100 / 1.1
		if i%2 == 1 {
			predicted = 100 / 0.9
		}
		d := store.PlannerDecision{ID: fmt.Sprint(i), At: time.Now().Add(time.Duration(i) * time.Second), PredictedMakespan: predicted, KeepMakespan: predicted, ActualSeconds: &actual}
		if err := b.SavePlannerDecision(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	margin, n, err := m.PlannerPredictionError(ctx)
	if err != nil || n != min(50, m.plannerEvidenceCapacity()) || margin < .099 || margin > .101 {
		t.Fatalf("%g %d %v", margin, n, err)
	}
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	pending, _ = b.ListPlannerActions(ctx, true, 0)
	if len(pending) != 1 {
		t.Fatalf("measured gain was not accepted: %+v", pending)
	}
}
func TestPlannerFailureCountsDoNotDisableHealthyReplicas(t *testing.T) {
	m, b, _ := plannerExecutorFixture(t)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		a := store.PlannerAction{ID: fmt.Sprint(i), Action: planner.Action{Model: "27B"}, Rollback: true, Error: "injected", StartedAt: time.Now()}
		if err := b.SavePlannerAction(ctx, a); err != nil {
			t.Fatal(err)
		}
		if err := m.finishPlannerAction(ctx, &a); err != nil {
			t.Fatal(err)
		}
	}
	if !m.plannerLive("27B") || !m.plannerLive("other") {
		t.Fatalf("runtime=%+v", m.PlannerRuntime())
	}
	restored := NewManager(quietLogger(), b, time.Second)
	defer restored.Close()
	if err := restored.ConfigurePlanner("live"); err != nil {
		t.Fatal(err)
	}
	if !restored.plannerLive("27B") {
		t.Fatal("failure count disabled model on restart")
	}
}
func TestPlannerResidencyReservationExcludesEveryCard(t *testing.T) {
	m, _, _ := plannerExecutorFixture(t)
	ctx := context.Background()
	target := m.targetByID("n-route3")
	holder := &domain.Workload{Request: domain.WorkloadRequest{ID: "planner-command:test", Disruption: domain.DisruptionLocked}}
	r, ok, reason, err := m.reserveTarget(ctx, target, holder, Requirements{})
	if err != nil || !ok {
		t.Fatalf("%v %s", err, reason)
	}
	defer m.releaseTarget(ctx, r)
	for _, id := range []string{"n-route2", "n-route3"} {
		tgt := m.targetByID(id)
		_, ok, _, err = m.reserveTarget(ctx, tgt, &domain.Workload{Request: domain.WorkloadRequest{ID: "other"}}, Requirements{Model: "27B"})
		if err != nil || ok {
			t.Fatalf("concurrent action on %s: %t %v", id, ok, err)
		}
	}
}

// Keep the first job running while testing admission fallback. MockAdapter's
// immediate success otherwise races the second admission under suite load.
type plannerSteeringAdapter struct{ *plannerTestAdapter }

func (*plannerSteeringAdapter) Observe(context.Context, domain.WorkloadRequest, *domain.ExecutionPlan, *domain.ExecutionHandle, Target) (Observation, error) {
	return Observation{Status: domain.WorkloadRunning}, nil
}

func TestPlannerSteersFirstAndFallsBackWhenFull(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Minute)
	defer m.Close()
	a := &plannerSteeringAdapter{newPlannerAdapter()}
	m.RegisterAdapter(a)
	m.SetModelCapacityPolicies(2, nil)
	for _, id := range []string{"fast", "planned"} {
		speed := 80.0
		if id == "planned" {
			speed = 30
		}
		a.resident[id+"/27B"] = true
		m.RegisterTarget(Target{ID: id, Adapter: "llamacpp", AcceleratorID: id + "-gpu", Models: []string{"27B"}, ResidentModels: []string{"27B"}, Enabled: true, SupportsModelLifecycle: true, ModelPools: map[string]ModelPool{"27B": {Slots: 1, PoolTokens: 8192, MaxRequestTokens: 8192, DecodeTPS: speed}}})
	}
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	m.planner.mu.Lock()
	m.planner.preferred = map[string]string{"27B": "planned"}
	m.planner.mu.Unlock()
	for i, want := range []string{"planned", "fast"} {
		w, _, err := b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(i), OwnerID: "o", Adapter: "llamacpp", QueuePolicy: domain.QueueWait, Payload: json.RawMessage(`{"model":"27B"}`)}, Status: domain.WorkloadQueued})
		if err != nil {
			t.Fatal(err)
		}
		m.tryAdmit(ctx, w)
		w, _ = b.GetWorkload(ctx, w.Request.ID)
		if w.Decision.TargetID != want || w.Status != domain.WorkloadRunning {
			t.Fatalf("want %s got %+v status %s", want, w.Decision, w.Status)
		}
	}
}

func TestPlannerRestartWaitsForRouterAdvertisement(t *testing.T) {
	m, b, _ := plannerExecutorFixture(t)
	ctx := context.Background()
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	restored := NewManager(quietLogger(), b, time.Second)
	defer restored.Close()
	calls := 0
	restored.SetNodeControl(func(context.Context, string, string, map[string]any, string) (map[string]any, error) {
		calls++
		return nil, fmt.Errorf("unexpected instance command")
	})
	if _, err := restored.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatal("missing router was treated as a new instance")
	}
	pending, _ := b.ListPlannerActions(ctx, true, 0)
	if len(pending) != 1 || pending[0].Next != 0 {
		t.Fatalf("%+v", pending)
	}
}
