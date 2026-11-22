package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type simpleBackendProbe struct {
	server *httptest.Server
	gate   <-chan struct{}
	status func(string) int

	mu         sync.Mutex
	models     []string
	requestIDs []string
	active     int
	maxActive  int
}

func newSimpleBackendProbe(t *testing.T, gate <-chan struct{}, status func(string) int) *simpleBackendProbe {
	t.Helper()
	probe := &simpleBackendProbe{gate: gate, status: status}
	probe.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model    string `json:"model"`
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		probe.mu.Lock()
		probe.models = append(probe.models, body.Model)
		if len(body.Messages) > 0 {
			probe.requestIDs = append(probe.requestIDs, body.Messages[0].Content)
		}
		probe.active++
		if probe.active > probe.maxActive {
			probe.maxActive = probe.active
		}
		probe.mu.Unlock()
		defer func() {
			probe.mu.Lock()
			probe.active--
			probe.mu.Unlock()
		}()
		if gate != nil {
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			}
		}
		code := http.StatusOK
		if status != nil {
			code = status(body.Model)
		}
		if code != http.StatusOK {
			http.Error(w, http.StatusText(code), code)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "data: {\"id\":\"run-%s\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":%q,\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":null}]}\n\n", body.Model, body.Model)
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":1,\"total_tokens\":3}}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(probe.server.Close)
	return probe
}

func (p *simpleBackendProbe) requestOrder() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.requestIDs...)
}

func (p *simpleBackendProbe) snapshot() ([]string, int, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.models...), p.active, p.maxActive
}

func simpleTestTarget(id, endpoint, resident string, models []string, slots int) Target {
	pools := make(map[string]ModelPool, len(models))
	for _, model := range models {
		pools[model] = ModelPool{PoolTokens: slots * 4096, Slots: slots, MaxRequestTokens: 4096}
	}
	return Target{
		ID: id, NodeID: "node-" + id, Adapter: "llamacpp", Endpoint: endpoint,
		AcceleratorID: id + "-gpu", Models: append([]string(nil), models...), ResidentModels: []string{resident},
		ModelPools: pools, SupportsModelLifecycle: true, MaxResidentModels: 1, Enabled: true,
	}
}

func newSimpleSchedulerManager(t *testing.T, backing *store.MemoryStore, targets ...Target) *Manager {
	t.Helper()
	m := NewManager(quietLogger(), backing, time.Second)
	m.SetLLMScheduler(LLMSchedulerSimple)
	m.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", nil))
	for _, target := range targets {
		m.RegisterTarget(target)
	}
	t.Cleanup(func() {
		m.Close()
	})
	return m
}

func createSimpleQueued(t *testing.T, backing *store.MemoryStore, id, model string, created time.Time, status domain.WorkloadStatus) {
	t.Helper()
	payload, _ := json.Marshal(map[string]any{"model": model, "messages": []map[string]string{{"role": "user", "content": id}}, "max_tokens": 1})
	req := domain.WorkloadRequest{ID: id, ItemID: id, OwnerID: "owner", PrincipalID: "principal", Plane: domain.PlaneOpenAI, Adapter: "llamacpp", WorkloadType: "llm.chat", Priority: 10, QueuePolicy: domain.QueueWait, Egress: domain.EgressLocalOnly, Payload: payload, CreatedAt: created}
	w := &domain.Workload{Request: req, Revision: 1, Status: status, CreatedAt: created, UpdatedAt: created}
	if status == domain.WorkloadWaiting {
		w.Decision = domain.AdmissionDecision{Blocker: "resident capacity is protected by policy or queued demand"}
	}
	if _, created, err := backing.CreateWorkload(context.Background(), w); err != nil || !created {
		t.Fatalf("create workload %s: created=%t err=%v", id, created, err)
	}
}

func waitSimpleWorkloads(t *testing.T, m *Manager, ids []string) []*domain.Workload {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rows := make([]*domain.Workload, 0, len(ids))
	for _, id := range ids {
		row, err := m.Wait(ctx, id)
		if err != nil {
			t.Fatalf("wait %s: %v", id, err)
		}
		rows = append(rows, row)
	}
	return rows
}

func waitProbeCounts(t *testing.T, want int, probes ...*simpleBackendProbe) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ready := true
		for _, probe := range probes {
			models, _, _ := probe.snapshot()
			ready = ready && len(models) >= want
		}
		if ready {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	counts := make([]int, len(probes))
	for i, probe := range probes {
		models, _, _ := probe.snapshot()
		counts[i] = len(models)
	}
	t.Fatalf("backend request counts did not reach %d: %v", want, counts)
}

func TestSimpleLLMSchedulerSpreads64JobsAcrossTwoRoutes(t *testing.T) {
	gate := make(chan struct{})
	left := newSimpleBackendProbe(t, gate, nil)
	right := newSimpleBackendProbe(t, gate, nil)
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing,
		simpleTestTarget("a-route", left.server.URL, "model", []string{"model"}, 4),
		simpleTestTarget("b-route", right.server.URL, "model", []string{"model"}, 4),
	)
	base := time.Now().UTC()
	ids := make([]string, 64)
	for i := range ids {
		ids[i] = fmt.Sprintf("job-%02d", i)
		createSimpleQueued(t, backing, ids[i], "model", base.Add(time.Duration(i)*time.Microsecond), domain.WorkloadQueued)
	}
	m.Start(context.Background())
	waitProbeCounts(t, 4, left, right)
	close(gate)
	for _, row := range waitSimpleWorkloads(t, m, ids) {
		if row.Status != domain.WorkloadSucceeded {
			t.Fatalf("workload did not succeed: id=%s status=%s error=%s", row.Request.ID, row.Status, row.Error)
		}
	}
	leftModels, _, leftMax := left.snapshot()
	rightModels, _, rightMax := right.snapshot()
	if len(leftModels) == 0 || len(rightModels) == 0 || leftMax < 4 || rightMax < 4 {
		t.Fatalf("backlog did not fill both routes to their slots: left=%d/max%d right=%d/max%d", len(leftModels), leftMax, len(rightModels), rightMax)
	}
	if transitions, _ := backing.ListResidencyTransitions(context.Background(), 100); len(transitions) != 0 {
		t.Fatalf("simple scheduling created residency transitions: %+v", transitions)
	}
	if residencies, _ := backing.ListModelResidencies(context.Background()); len(residencies) != 0 {
		t.Fatalf("simple scheduling created residency projections: %+v", residencies)
	}
	if operations, _ := backing.ListLLMCheckpointOperations(context.Background(), ""); len(operations) != 0 {
		t.Fatalf("simple scheduling created checkpoint operations: %+v", operations)
	}
	for _, target := range []Target{m.targetByID("a-route"), m.targetByID("b-route")} {
		if _, err := backing.GetAcceleratorLease(context.Background(), target.AcceleratorID); err == nil {
			t.Fatalf("simple scheduling created accelerator lease for %s", target.ID)
		}
	}
}

func TestSimpleLLMSchedulerKeepsLoadedModelAffinity(t *testing.T) {
	left := newSimpleBackendProbe(t, nil, nil)
	right := newSimpleBackendProbe(t, nil, nil)
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing,
		simpleTestTarget("a-route", left.server.URL, "x", []string{"x", "y"}, 1),
		simpleTestTarget("b-route", right.server.URL, "y", []string{"x", "y"}, 1),
	)
	now := time.Now().UTC()
	createSimpleQueued(t, backing, "x-job", "x", now, domain.WorkloadQueued)
	createSimpleQueued(t, backing, "y-job", "y", now.Add(time.Microsecond), domain.WorkloadQueued)
	m.Start(context.Background())
	rows := waitSimpleWorkloads(t, m, []string{"x-job", "y-job"})
	if rows[0].Plan.TargetID != "a-route" || rows[1].Plan.TargetID != "b-route" {
		t.Fatalf("loaded-model affinity crossed routes: x=%s y=%s", rows[0].Plan.TargetID, rows[1].Plan.TargetID)
	}
	leftModels, _, _ := left.snapshot()
	rightModels, _, _ := right.snapshot()
	if len(leftModels) != 1 || leftModels[0] != "x" || len(rightModels) != 1 || rightModels[0] != "y" {
		t.Fatalf("backend models crossed: left=%v right=%v", leftModels, rightModels)
	}
}

func TestSimpleLLMSchedulerNeverSwapsMidFlightAndMaySwapWhenIdle(t *testing.T) {
	gate := make(chan struct{})
	probe := newSimpleBackendProbe(t, gate, nil)
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing, simpleTestTarget("route", probe.server.URL, "x", []string{"x", "y"}, 1))
	now := time.Now().UTC()
	createSimpleQueued(t, backing, "x-job", "x", now, domain.WorkloadQueued)
	createSimpleQueued(t, backing, "y-job", "y", now.Add(time.Microsecond), domain.WorkloadQueued)
	m.Start(context.Background())
	waitProbeCounts(t, 1, probe)
	time.Sleep(350 * time.Millisecond)
	models, active, _ := probe.snapshot()
	if len(models) != 1 || models[0] != "x" || active != 1 {
		t.Fatalf("route swapped while x was in flight: models=%v active=%d", models, active)
	}
	close(gate)
	rows := waitSimpleWorkloads(t, m, []string{"x-job", "y-job"})
	for _, row := range rows {
		if row.Status != domain.WorkloadSucceeded {
			t.Fatalf("workload failed: %+v", row)
		}
	}
	models, _, _ = probe.snapshot()
	if len(models) != 2 || models[0] != "x" || models[1] != "y" {
		t.Fatalf("idle route did not swap from x to y: %v", models)
	}
}

func TestSimpleLLMSchedulerRouteErrorRetryAndPermanent4xx(t *testing.T) {
	left := newSimpleBackendProbe(t, nil, func(model string) int {
		if model == "retry" {
			return http.StatusInternalServerError
		}
		return http.StatusBadRequest
	})
	right := newSimpleBackendProbe(t, nil, nil)
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing,
		simpleTestTarget("a-route", left.server.URL, "retry", []string{"retry", "permanent"}, 1),
		simpleTestTarget("b-route", right.server.URL, "retry", []string{"retry", "permanent"}, 1),
	)
	now := time.Now().UTC()
	createSimpleQueued(t, backing, "retry-job", "retry", now, domain.WorkloadQueued)
	m.Start(context.Background())
	retried := waitSimpleWorkloads(t, m, []string{"retry-job"})[0]
	if retried.Status != domain.WorkloadSucceeded || retried.ExecutionAttempts != 2 || retried.Plan.TargetID != "b-route" {
		t.Fatalf("transient route failure did not fail over once: %+v", retried)
	}
	createSimpleQueued(t, backing, "permanent-job", "permanent", time.Now().UTC(), domain.WorkloadQueued)
	m.signal()
	permanent := waitSimpleWorkloads(t, m, []string{"permanent-job"})[0]
	if permanent.Status != domain.WorkloadFailed || permanent.ExecutionAttempts != 1 {
		t.Fatalf("permanent 4xx was retried or did not fail: %+v", permanent)
	}
	rightModels, _, _ := right.snapshot()
	for _, model := range rightModels {
		if model == "permanent" {
			t.Fatalf("permanent 4xx was retried on the other route: %v", rightModels)
		}
	}
}

func TestSimpleLLMSchedulerPicksUpLegacyWaitingRows(t *testing.T) {
	probe := newSimpleBackendProbe(t, nil, nil)
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing, simpleTestTarget("route", probe.server.URL, "model", []string{"model"}, 1))
	createSimpleQueued(t, backing, "legacy-waiter", "model", time.Now().UTC().Add(-time.Hour), domain.WorkloadWaiting)
	m.Start(context.Background())
	row := waitSimpleWorkloads(t, m, []string{"legacy-waiter"})[0]
	if row.Status != domain.WorkloadSucceeded || row.Plan == nil || row.Plan.TargetID != "route" {
		t.Fatalf("legacy waiting row was not adopted: %+v", row)
	}
}

func TestSimpleLLMGhostRunningIsRequeuedAndLiveExecutionIsUntouched(t *testing.T) {
	backing := store.NewMemoryStore()
	now := time.Now().UTC()
	createSimpleQueued(t, backing, "lost", "model", now.Add(-time.Hour), domain.WorkloadRunning)
	createSimpleQueued(t, backing, "live", "model", now.Add(-time.Hour), domain.WorkloadRunning)
	for _, id := range []string{"lost", "live"} {
		row, _ := backing.GetWorkload(context.Background(), id)
		row.Plan = &domain.ExecutionPlan{ID: "plan-" + id, Model: "model"}
		row.StartedAt = &now
		row.UpdatedAt = now.Add(-3 * time.Minute)
		if _, err := backing.UpdateWorkload(context.Background(), row); err != nil {
			t.Fatal(err)
		}
	}
	m := newSimpleSchedulerManager(t, backing)
	m.simpleLLM.mu.Lock()
	m.simpleLLM.running["live"] = simpleLLMAssignment{routeID: "route"}
	m.simpleLLM.mu.Unlock()
	rows, err := backing.ListControllerWorkloads(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	m.reconcileSimpleLLMGhosts(context.Background(), rows, now)
	lost, _ := backing.GetWorkload(context.Background(), "lost")
	if lost.Status != domain.WorkloadWaiting || lost.Plan != nil || lost.Execution != nil || lost.Decision.Blocker != simpleLLMGhostBlocker {
		t.Fatalf("orphaned running workload not requeued: %+v", lost)
	}
	live, _ := backing.GetWorkload(context.Background(), "live")
	if live.Status != domain.WorkloadRunning {
		t.Fatalf("live simple execution was changed: %+v", live)
	}
}

func TestSimpleLLMGhostFailsAfterThreePriorRequeues(t *testing.T) {
	backing := store.NewMemoryStore()
	now := time.Now().UTC()
	createSimpleQueued(t, backing, "lost-three-times", "model", now.Add(-time.Hour), domain.WorkloadRunning)
	row, _ := backing.GetWorkload(context.Background(), "lost-three-times")
	row.Plan = &domain.ExecutionPlan{ID: "old-plan", Model: "model"}
	row.TargetRetryAfter = map[string]time.Time{simpleLLMGhostCountKey: time.Unix(3, 0).UTC()}
	row.UpdatedAt = now.Add(-3 * time.Minute)
	if _, err := backing.UpdateWorkload(context.Background(), row); err != nil {
		t.Fatal(err)
	}
	m := newSimpleSchedulerManager(t, backing)
	rows, err := backing.ListControllerWorkloads(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	m.reconcileSimpleLLMGhosts(context.Background(), rows, now)
	failed, _ := backing.GetWorkload(context.Background(), "lost-three-times")
	if failed.Status != domain.WorkloadFailed || !strings.Contains(failed.Error, "failed after 3 requeues") {
		t.Fatalf("ghost with three prior requeues was not failed: %+v", failed)
	}
}

type simpleTerminalOutageStore struct {
	*store.MemoryStore
	outage atomic.Bool
}

func (s *simpleTerminalOutageStore) CompareAndSwapWorkload(ctx context.Context, w *domain.Workload, revision uint64, status domain.WorkloadStatus, owner string) (*domain.Workload, error) {
	if s.outage.Load() {
		return nil, errors.New("simulated store outage")
	}
	return s.MemoryStore.CompareAndSwapWorkload(ctx, w, revision, status, owner)
}

func TestSimpleLLMGhostTerminalWriteRetriesAfterStoreReturns(t *testing.T) {
	backing := &simpleTerminalOutageStore{MemoryStore: store.NewMemoryStore()}
	createSimpleQueued(t, backing.MemoryStore, "terminal", "model", time.Now().UTC(), domain.WorkloadRunning)
	running, _ := backing.GetWorkload(context.Background(), "terminal")
	running.Plan = &domain.ExecutionPlan{ID: "terminal-plan", Model: "model"}
	if _, err := backing.UpdateWorkload(context.Background(), running); err != nil {
		t.Fatal(err)
	}
	m := newSimpleSchedulerManager(t, backing.MemoryStore)
	ctx, cancel := context.WithCancel(context.Background())
	m.managerCtx = ctx
	t.Cleanup(cancel)
	backing.outage.Store(true)
	done := make(chan *domain.Workload, 1)
	terminal := *running
	terminal.Status = domain.WorkloadSucceeded
	terminal.UpdatedAt = time.Now().UTC()
	finished := terminal.UpdatedAt
	terminal.FinishedAt = &finished
	go func() { done <- m.persistSimpleLLMTerminal(&terminal) }()
	time.Sleep(400 * time.Millisecond)
	backing.outage.Store(false)
	select {
	case persisted := <-done:
		if persisted == nil || persisted.Status != domain.WorkloadSucceeded {
			t.Fatalf("terminal retry did not persist success: %+v", persisted)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("terminal retry did not finish after the store returned")
	}
}

func TestSimpleLLMSchedulerHonorsCalibrationFence(t *testing.T) {
	probe := newSimpleBackendProbe(t, nil, nil)
	backing := store.NewMemoryStore()
	target := simpleTestTarget("route", probe.server.URL, "model", []string{"model"}, 1)
	m := newSimpleSchedulerManager(t, backing, target)
	m.SetCalibrationHold(target.NodeID, "calibrating")
	createSimpleQueued(t, backing, "fenced", "model", time.Now().UTC(), domain.WorkloadQueued)
	m.Start(context.Background())
	time.Sleep(400 * time.Millisecond)
	if order := probe.requestOrder(); len(order) != 0 {
		t.Fatalf("calibration-fenced route received work: %v", order)
	}
	row, err := backing.GetWorkload(context.Background(), "fenced")
	if err != nil || row.Status != domain.WorkloadWaiting {
		t.Fatalf("fenced workload was not kept waiting: row=%+v err=%v", row, err)
	}
	m.SetCalibrationHold(target.NodeID, "")
	m.signal()
	row = waitSimpleWorkloads(t, m, []string{"fenced"})[0]
	if row.Status != domain.WorkloadSucceeded {
		t.Fatalf("workload did not run after calibration fence cleared: %+v", row)
	}
}

func TestLegacyLLMSchedulerRemainsTheDefault(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	t.Cleanup(m.Close)
	if m.simpleLLMEnabled() || m.llmScheduler != LLMSchedulerLegacy {
		t.Fatalf("new manager did not retain legacy default: %q", m.llmScheduler)
	}
	m.simpleLLM.mu.Lock()
	routes, running := len(m.simpleLLM.routes), len(m.simpleLLM.running)
	m.simpleLLM.mu.Unlock()
	if routes != 0 || running != 0 {
		t.Fatalf("legacy manager unexpectedly initialized simple route work: routes=%d running=%d", routes, running)
	}
}

func TestSimpleLLMSchedulerPriorityThenAgeOrdering(t *testing.T) {
	gate := make(chan struct{})
	probe := newSimpleBackendProbe(t, gate, nil)
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing, simpleTestTarget("route", probe.server.URL, "m", []string{"m"}, 1))
	base := time.Now().UTC()
	for _, tc := range []struct {
		id       string
		priority int
		age      time.Duration
	}{{"young-low", 1, 0}, {"old-high", 9, -time.Second}, {"young-high", 9, 0}} {
		createSimpleQueued(t, backing, tc.id, "m", base.Add(tc.age), domain.WorkloadQueued)
		row, _ := backing.GetWorkload(context.Background(), tc.id)
		row.Request.Priority = tc.priority
		if _, err := backing.UpdateWorkload(context.Background(), row); err != nil {
			t.Fatal(err)
		}
	}
	m.Start(context.Background())
	waitProbeCounts(t, 1, probe)
	models, _, _ := probe.snapshot()
	_ = models
	close(gate)
	waitSimpleWorkloads(t, m, []string{"young-low", "old-high", "young-high"})
	order := probe.requestOrder()
	if len(order) != 3 || order[0] != "old-high" || order[1] != "young-high" || order[2] != "young-low" {
		t.Fatalf("priority/age order was not honored: %v", order)
	}
}

// A card's "Serves" list keeps other models off it; other cards still take
// them, and an empty list means any model (2026-11-20).
func TestAcceleratorModelListLimitsWhatACardServes(t *testing.T) {
	backing := store.NewMemoryStore()
	a := simpleTestTarget("a", "http://127.0.0.1:1", "qwen", []string{"qwen", "gemma"}, 2)
	b := simpleTestTarget("b", "http://127.0.0.1:2", "gemma", []string{"qwen", "gemma"}, 2)
	m := newSimpleSchedulerManager(t, backing, a, b)
	routes := func(model string) []string {
		createSimpleQueued(t, backing, "w-"+model, model, time.Now(), domain.WorkloadQueued)
		w, _ := backing.GetWorkload(context.Background(), "w-"+model)
		req, err := m.adapters["llamacpp"].Requirements(context.Background(), w.Request)
		if err != nil {
			t.Fatal(err)
		}
		candidates, _ := m.simpleLLMCandidates(context.Background(), w, req)
		var ids []string
		for _, c := range candidates {
			ids = append(ids, c.target.ID)
		}
		sort.Strings(ids)
		return ids
	}
	m.SetAcceleratorModels([]*store.AcceleratorModels{{AcceleratorID: "a-gpu", Models: []string{"qwen"}}})
	if got := routes("gemma"); strings.Join(got, ",") != "b" {
		t.Fatalf("gemma routes %v, want only b (a serves qwen only)", got)
	}
	if got := routes("qwen"); strings.Join(got, ",") != "a,b" {
		t.Fatalf("qwen routes %v, want a,b", got)
	}
	m.SetAcceleratorModels([]*store.AcceleratorModels{{AcceleratorID: "a-gpu", Models: nil}})
	createSimpleQueued(t, backing, "w-gemma2", "gemma", time.Now(), domain.WorkloadQueued)
	w, _ := backing.GetWorkload(context.Background(), "w-gemma2")
	req, _ := m.adapters["llamacpp"].Requirements(context.Background(), w.Request)
	if candidates, _ := m.simpleLLMCandidates(context.Background(), w, req); len(candidates) != 2 {
		t.Fatalf("an empty list must mean any model: %d candidates", len(candidates))
	}
}

// A card reserved for mining (or ComfyUI) takes no simple-scheduler LLM work;
// the check was missing, so Mining only cards kept taking jobs (2026-11-20).
func TestSimpleSchedulerSkipsReservedCards(t *testing.T) {
	backing := store.NewMemoryStore()
	a := simpleTestTarget("a", "http://127.0.0.1:1", "qwen", []string{"qwen"}, 2)
	b := simpleTestTarget("b", "http://127.0.0.1:2", "qwen", []string{"qwen"}, 2)
	m := newSimpleSchedulerManager(t, backing, a, b)
	for _, reservedFor := range []string{"mining", "comfy"} {
		m.SetAcceleratorReservations([]*store.AcceleratorReservation{{AcceleratorID: "a-gpu", ReservedFor: reservedFor}})
		id := "w-" + reservedFor
		createSimpleQueued(t, backing, id, "qwen", time.Now(), domain.WorkloadQueued)
		w, _ := backing.GetWorkload(context.Background(), id)
		req, err := m.adapters["llamacpp"].Requirements(context.Background(), w.Request)
		if err != nil {
			t.Fatal(err)
		}
		candidates, _ := m.simpleLLMCandidates(context.Background(), w, req)
		if len(candidates) != 1 || candidates[0].target.ID != "b" {
			t.Fatalf("%s: want only b, got %d candidates", reservedFor, len(candidates))
		}
	}
}

// Dynamic reservation: once a model's real outputs are known, a job reserves its
// prompt plus 1.25x their p95, not its declared max_tokens (2026-11-21).
func TestSimpleLLMReservationLearnsRealOutputs(t *testing.T) {
	m := &Manager{simpleLLM: newSimpleLLMState()}
	req := Requirements{Model: "qwen", ContextTokens: 6000 + 8000, OutputTokens: 8000}
	if got := m.simpleLLMReservedTokens(req); got != 14000 {
		t.Fatalf("no history: reserve the declared total, got %d", got)
	}
	for i := 0; i < simpleLLMOutputMinSeen; i++ {
		m.simpleLLMNoteOutput("qwen", int64(800+i*10)) // 800..990
	}
	got := m.simpleLLMReservedTokens(req)
	if got < 6000+990 || got > 6000+1300 {
		t.Fatalf("learned: want prompt + ~1.25x p95 output (~7240), got %d", got)
	}
	for i := 0; i < simpleLLMOutputWindow; i++ {
		m.simpleLLMNoteOutput("qwen", 20000)
	}
	if got := m.simpleLLMReservedTokens(req); got != 14000 {
		t.Fatalf("never more than declared: got %d", got)
	}
	if got := m.simpleLLMReservedTokens(Requirements{Model: "other", ContextTokens: 9000, OutputTokens: 4000}); got != 9000 {
		t.Fatalf("other models keep their declared budget: got %d", got)
	}
}
