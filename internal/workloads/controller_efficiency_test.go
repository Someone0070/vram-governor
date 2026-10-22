package workloads

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

type efficiencyStore struct {
	*store.MemoryStore
	revisions, bodies, outcomeCalls, outcomeRows, scores, historyCalls, progressCalls int
	bodyBytes, outcomeBytes, historyBytes, progressBytes                              int
}

func (s *efficiencyStore) ListWorkloadRevisions(ctx context.Context, ids []string) ([]store.WorkloadRevision, error) {
	s.revisions++
	return s.MemoryStore.ListWorkloadRevisions(ctx, ids)
}
func (s *efficiencyStore) GetWorkload(ctx context.Context, id string) (*domain.Workload, error) {
	s.bodies++
	w, err := s.MemoryStore.GetWorkload(ctx, id)
	if err == nil {
		b, _ := json.Marshal(w)
		s.bodyBytes += len(b)
	}
	return w, err
}
func (s *efficiencyStore) ListWorkloadOutcomes(ctx context.Context, ids []string) ([]store.WorkloadOutcome, error) {
	s.outcomeCalls++
	rows, err := s.MemoryStore.ListWorkloadOutcomes(ctx, ids)
	s.outcomeRows += len(rows)
	b, _ := json.Marshal(rows)
	s.outcomeBytes += len(b)
	return rows, err
}
func (s *efficiencyStore) ScorePlannerDecision(ctx context.Context, id string, at time.Time, seconds float64, failed int) error {
	s.scores++
	return s.MemoryStore.ScorePlannerDecision(ctx, id, at, seconds, failed)
}
func (s *efficiencyStore) ListProgressWorkloadSamples(ctx context.Context, since time.Time, limit int) ([]*domain.Workload, error) {
	s.progressCalls++
	rows, err := s.MemoryStore.ListProgressWorkloadSamples(ctx, since, limit)
	b, _ := json.Marshal(rows)
	s.progressBytes += len(b)
	return rows, err
}
func (s *efficiencyStore) ListPlannerWorkloadSamples(ctx context.Context, since time.Time, limit int) ([]*domain.Workload, error) {
	s.historyCalls++
	rows, err := s.MemoryStore.ListPlannerWorkloadSamples(ctx, since, limit)
	b, _ := json.Marshal(rows)
	s.historyBytes += len(b)
	return rows, err
}
func (*efficiencyStore) ListLatestWorkloadSummaries(context.Context, int) ([]*domain.Workload, error) {
	return nil, fmt.Errorf("unchanged summaries must not decode")
}
func (*efficiencyStore) ListControllerWorkloads(context.Context) ([]*domain.Workload, error) {
	return nil, fmt.Errorf("full controller scan")
}
func (*efficiencyStore) ListRecentWorkloads(context.Context, time.Time) ([]*domain.Workload, error) {
	return nil, fmt.Errorf("full recent scan")
}

func efficiencyFixture(tb testing.TB, history int) (*Manager, *efficiencyStore) {
	tb.Helper()
	ctx := context.Background()
	s := &efficiencyStore{MemoryStore: store.NewMemoryStore()}
	m := NewManager(quietLogger(), s, time.Second)
	tb.Cleanup(m.Close)
	payload, _ := json.Marshal(map[string]any{"model": "qwen3.8-27b-q5_k_m", "prompt": strings.Repeat("x", 256<<10), "max_tokens": 4096})
	now := time.Now().UTC()
	for i := 0; i < 15; i++ {
		status := domain.WorkloadWaiting
		if i < 9 {
			status = domain.WorkloadRunning
		}
		if _, _, err := s.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(i), Adapter: "llamacpp", Payload: payload}, Status: status, CreatedAt: now}); err != nil {
			tb.Fatal(err)
		}
	}
	finished := now.Add(-time.Hour)
	for i := 0; i < history; i++ {
		if _, _, err := s.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("finished-%d", i), Adapter: "llamacpp", Payload: json.RawMessage("{\"model\":\"qwen3.8-27b-q5_k_m\"}")}, Status: domain.WorkloadSucceeded, CreatedAt: finished, FinishedAt: &finished}); err != nil {
			tb.Fatal(err)
		}
	}
	for i := 0; i < history*10; i++ {
		id := fmt.Sprintf("command-%d", i)
		if _, _, err := s.CreateNodeCommand(ctx, &domain.NodeCommand{ID: id, IdempotencyKey: id, NodeID: "node", Command: "query_model_state", Status: domain.NodeCommandSucceeded, CreatedAt: finished, CompletedAt: &finished}); err != nil {
			tb.Fatal(err)
		}
	}
	return m, s
}

func TestControllerProductionShapedPassBounds(t *testing.T) {
	for _, history := range []int{0, 5000} {
		t.Run(fmt.Sprint(history), func(t *testing.T) {
			m, s := efficiencyFixture(t, history)
			ctx := context.Background()
			if _, err := m.PlannerSnapshot(ctx); err != nil {
				t.Fatal(err)
			}
			if s.bodies != 15 {
				t.Fatalf("cold active hydration=%d", s.bodies)
			}
			if s.historyBytes > m.plannerEvidenceCapacity()*4096 {
				t.Fatalf("history decode bytes=%d", s.historyBytes)
			}
			bodies, bodyBytes, revisions := s.bodies, s.bodyBytes, s.revisions
			for i := 0; i < 3; i++ {
				if _, err := m.PlannerSnapshot(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := m.refreshInstanceHolds(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := m.progressRows(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if s.progressCalls != 1 {
				t.Fatalf("same cadence watchdog history calls=%d", s.progressCalls)
			}
			if s.bodies != bodies || s.bodyBytes != bodyBytes || s.revisions != revisions {
				t.Fatalf("same cadence decoded bodies=%d bytes=%d revision calls=%d", s.bodies-bodies, s.bodyBytes-bodyBytes, s.revisions-revisions)
			}
			m.planner.derived.at = time.Time{}
			if _, _, err := m.controllerFacts(ctx); err != nil {
				t.Fatal(err)
			}
			if s.bodies != bodies || s.revisions != revisions+1 {
				t.Fatal("unchanged next cadence hydrated metadata")
			}
			w, err := s.MemoryStore.GetWorkload(ctx, "0")
			if err != nil {
				t.Fatal(err)
			}
			w.Progress = 0.5
			if _, err = s.UpdateWorkload(ctx, w); err != nil {
				t.Fatal(err)
			}
			m.planner.derived.at = time.Time{}
			if _, _, err = m.controllerFacts(ctx); err != nil {
				t.Fatal(err)
			}
			if s.bodies != bodies+1 {
				t.Fatalf("changed revision bodies=%d", s.bodies-bodies)
			}
			t.Logf("history=%d commands=%d cold_active_bytes=%d warm_body_bytes=0 changed_bodies=1", history, history*10, bodyBytes)
		})
	}
}

func TestPlannerScoresChangedOutcomesOnceWithoutBodies(t *testing.T) {
	m, s := efficiencyFixture(t, 0)
	ctx := context.Background()
	m.planner.scoresLoaded = true
	at := time.Now().Add(-time.Minute)
	d := store.PlannerDecision{ID: "score", At: at, JobIDs: []string{"0", "1"}}
	if err := s.SavePlannerDecision(ctx, d); err != nil {
		t.Fatal(err)
	}
	m.rememberPlannerScore(d)
	if err := m.scorePlanner(ctx, s); err != nil {
		t.Fatal(err)
	}
	calls := s.outcomeCalls
	m.planner.scoresAt = time.Time{}
	if err := m.scorePlanner(ctx, s); err != nil {
		t.Fatal(err)
	}
	if s.outcomeCalls != calls || s.bodies != 0 || s.scores != 0 {
		t.Fatal("unchanged outcomes reread or scored")
	}
	for _, id := range d.JobIDs {
		w, _ := s.MemoryStore.GetWorkload(ctx, id)
		finished := time.Now()
		w.Status = domain.WorkloadSucceeded
		w.FinishedAt = &finished
		if _, err := s.UpdateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	m.planner.scoresAt = time.Time{}
	if err := m.scorePlanner(ctx, s); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		m.planner.scoresAt = time.Time{}
		if err := m.scorePlanner(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if s.scores != 1 || s.bodies != 0 || s.outcomeRows != 4 || s.outcomeBytes >= 4096 {
		t.Fatalf("scores=%d bodies=%d outcomes=%d bytes=%d", s.scores, s.bodies, s.outcomeRows, s.outcomeBytes)
	}
}

func TestPlannerAdmissionDigestIgnoresOnlyRunningProgress(t *testing.T) {
	s := planner.Snapshot{Jobs: []planner.Job{{ID: "running", Model: "qwen", Running: true, PlacementID: "gpu", PromptTokens: 100, OutputTokens: 4096, Context: 8192}, {ID: "waiting", Model: "qwen", OutputTokens: 4096}}}
	before := plannerAdmissionDigest(s)
	exact := planner.Digest(s)
	s.Jobs[0].PromptTokens = 0
	s.Jobs[0].OutputTokens = 3000
	s.Jobs[0].Context = 9000
	if plannerAdmissionDigest(s) != before || planner.Digest(s) == exact {
		t.Fatal("token progress defeated admission guard or exact replay digest")
	}
	s.Jobs[0].Running = false
	if plannerAdmissionDigest(s) == before {
		t.Fatal("completion/admission fact ignored")
	}
	s.Jobs[0].Running = true
	s.Jobs[1].OutputTokens++
	if plannerAdmissionDigest(s) == before {
		t.Fatal("waiting request change ignored")
	}
}

func TestPlannerCandidateLogsOnlyRemovedSetChanges(t *testing.T) {
	var logs bytes.Buffer
	m := NewManager(slog.New(slog.NewTextHandler(&logs, nil)), store.NewMemoryStore(), time.Second)
	defer m.Close()
	for i := 0; i < 100; i++ {
		m.recordCandidateStatusLocked(plannerCandidateStatus{Total: i + 2, Eligible: i + 1, Removed: []removedPlannerCandidate{{ID: "gpu", Model: "qwen", Reason: fmt.Sprint(i)}}})
	}
	if n := strings.Count(logs.String(), "planner candidates filtered"); n != 1 {
		t.Fatalf("unchanged removed set logs=%d", n)
	}
	m.recordCandidateStatusLocked(plannerCandidateStatus{})
	if n := strings.Count(logs.String(), "planner candidates filtered"); n != 2 {
		t.Fatalf("recovery logs=%d", n)
	}
}

func BenchmarkControllerProductionWarmPass(b *testing.B) {
	m, s := efficiencyFixture(b, 5000)
	ctx := context.Background()
	if _, err := m.PlannerSnapshot(ctx); err != nil {
		b.Fatal(err)
	}
	bodies, bodyBytes := s.bodies, s.bodyBytes
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := m.controllerFacts(ctx); err != nil {
			b.Fatal(err)
		}
		if _, err := m.refreshInstanceHolds(ctx); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if s.bodies != bodies {
		b.Fatalf("warm body reads=%d", s.bodies-bodies)
	}
	b.ReportMetric(float64(s.bodyBytes-bodyBytes)/float64(max(1, b.N)), "decode-B/op")
}

func TestPlannerScoreSweepDoesNotLoseEvictedPendingDecisions(t *testing.T) {
	m, s := efficiencyFixture(t, 0)
	ctx := context.Background()
	w, _ := s.MemoryStore.GetWorkload(ctx, "0")
	now := time.Now()
	w.Status = domain.WorkloadSucceeded
	w.FinishedAt = &now
	if _, err := s.UpdateWorkload(ctx, w); err != nil {
		t.Fatal(err)
	}
	const decisions = 15
	for i := 0; i < decisions; i++ {
		d := store.PlannerDecision{ID: fmt.Sprint("pending-", i), At: now.Add(time.Duration(i-decisions) * time.Second), JobIDs: []string{"0"}}
		if err := s.SavePlannerDecision(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < decisions; i++ {
		m.planner.scoresAt = time.Time{}
		if err := m.scorePlanner(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if s.scores != decisions || s.bodies != 0 {
		t.Fatalf("scores=%d want=%d body reads=%d", s.scores, decisions, s.bodies)
	}
}

func TestPlannerLiveTokenProgressDoesNotRunSearchAgain(t *testing.T) {
	m, b := plannerFixture(t)
	defer m.Close()
	ctx := context.Background()
	w, err := b.GetWorkload(ctx, "job-0")
	if err != nil {
		t.Fatal(err)
	}
	w.Status = domain.WorkloadRunning
	w.Decision.TargetID = "n-route2"
	if _, err := b.UpdateWorkload(ctx, w); err != nil {
		t.Fatal(err)
	}
	emit, done := m.trackLiveProgress(w.Request.ID, w.Request.Payload, func([]byte) error { return nil })
	defer done()
	if _, err := m.PlannerSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	// A completed search records the digest guard; an unfinished (budget-
	// exhausted) one must not, so give this pass enough budget to finish.
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	at, digest := m.planner.ramPlanAt, m.planner.lastDigest
	if digest == "" {
		t.Fatal("search did not set guard")
	}
	before, err := m.PlannerSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if err := emit([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"token\"}}]}\n\n")); err != nil {
			t.Fatal(err)
		}
	}
	after, err := m.PlannerSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	find := func(s planner.Snapshot) float64 {
		for _, j := range s.Jobs {
			if j.ID == w.Request.ID {
				return j.OutputTokens
			}
		}
		return -1
	}
	if find(after) >= find(before) {
		t.Fatal("fixture did not advance live token progress")
	}
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	if !m.planner.ramPlanAt.Equal(at) || m.planner.lastDigest != digest {
		t.Fatal("stream counters ran another search")
	}
}

func TestControllerWatchdogProjectionPreservesBound(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Millisecond, time.Millisecond)
	createEventWaiter(t, b, "wait", target.Adapter, "old")
	m.ConfigureProgress("", func(context.Context, string, time.Duration) error { return nil }, nil)
	now := time.Now()
	progressTick(m, now)
	m.checkProgress(context.Background(), now.Add(bound))
	m.asyncWG.Wait()
	states := m.ProgressStatus()
	if len(states) != 1 || states[0].Bound != bound || states[0].Step != 1 {
		t.Fatalf("projected bound/state changed: wanted %s step 1; got %+v", bound, states)
	}
}
