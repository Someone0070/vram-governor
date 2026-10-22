package workloads

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestEndedReservationCannotReleaseReplacement(t *testing.T) {
	for _, path := range []string{"same-target-reattach", "other-target-retry"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			mgr, _, target, _ := overcommitFixture(t)
			w := &domain.Workload{Request: domain.WorkloadRequest{ID: path}}
			old, ok, reason, err := mgr.reserveTarget(ctx, target, w, Requirements{Model: "27b", ContextTokens: 20000})
			if err != nil || !ok {
				t.Fatalf("old reserve: %v %s %v", ok, reason, err)
			}
			// A second admission must wait for the previous segment to release.
			if _, duplicate, _, _ := mgr.reserveTarget(ctx, target, w, Requirements{Model: "27b", ContextTokens: 20000}); duplicate {
				t.Fatal("duplicate admission overwrote an owned placement")
			}
			if err := mgr.releaseTarget(ctx, old); err != nil {
				t.Fatal(err)
			}
			// A fallback can use a different target and physical lease.
			if path == "other-target-retry" {
				target.ID = "fallback"
				target.AcceleratorID = "gpu1"
				mgr.RegisterTarget(target)
			}
			// An ended segment's deferred cleanup can run after the same ID was admitted again.
			next, ok, reason, err := mgr.reserveTarget(ctx, target, w, Requirements{Model: "27b", ContextTokens: 20000})
			if err != nil || !ok {
				t.Fatalf("replacement reserve: %v %s %v", ok, reason, err)
			}
			if err := mgr.releaseTarget(ctx, old); err != nil {
				t.Fatal(err)
			}
			mgr.placementMu.Lock()
			_, present := mgr.activePlacements[path]
			count := mgr.targetActive[target.ID]
			mgr.placementMu.Unlock()
			if !present || count != 1 {
				t.Fatalf("old %s finalizer damaged replacement: present=%v count=%d", path, present, count)
			}
			if err := mgr.releaseTarget(ctx, next); err != nil {
				t.Fatal(err)
			}
			if err := mgr.releaseTarget(ctx, next); err != nil {
				t.Fatal(err)
			}
			mgr.placementMu.Lock()
			remaining := len(mgr.activePlacements)
			count = mgr.targetActive[target.ID]
			mgr.placementMu.Unlock()
			if remaining != 0 || count != 0 {
				t.Fatalf("release not exact: placements=%d count=%d", remaining, count)
			}
		})
	}
}

func TestPoolReconcilesStoreBeforeFull(t *testing.T) {
	for _, status := range []domain.WorkloadStatus{domain.WorkloadSucceeded, domain.WorkloadFailed, domain.WorkloadCancelled, domain.WorkloadQueued, domain.WorkloadWaiting} {
		t.Run(string(status), func(t *testing.T) {
			ctx := context.Background()
			mgr, _, target, _ := overcommitFixture(t)
			_, _, err := mgr.store.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "leaked"}, Status: status})
			if err != nil {
				t.Fatal(err)
			}
			mgr.placementMu.Lock()
			mgr.activePlacements["leaked"] = activePlacement{workloadID: "leaked", targetID: target.ID, acceleratorID: target.AcceleratorID, model: "27b", contextTokens: 99000}
			mgr.targetActive[target.ID] = 1
			mgr.placementMu.Unlock()
			_, ok, reason, err := mgr.reserveTarget(ctx, target, &domain.Workload{Request: domain.WorkloadRequest{ID: "new"}}, Requirements{Model: "27b", ContextTokens: 30000, OutputTokens: 10000})
			if err != nil || !ok || strings.Contains(reason, "context pool is full") {
				t.Fatalf("idle store pool blocked: admitted=%v reason=%s err=%v", ok, reason, err)
			}
		})
	}
}

func TestPlacementReconcilerKeepsRunningAndLive(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		status domain.WorkloadStatus
		target string
		live   bool
		keep   bool
	}{
		{"running", domain.WorkloadRunning, "triple", false, true},
		{"running-other-target", domain.WorkloadRunning, "elsewhere", false, false},
		{"running-without-plan", domain.WorkloadRunning, "", false, false},
		{"terminal-live", domain.WorkloadFailed, "triple", true, true},
		{"queued-live", domain.WorkloadQueued, "", true, true},
		{"missing", "", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, _, target, _ := overcommitFixture(t)
			if tc.status != "" {
				w := &domain.Workload{Request: domain.WorkloadRequest{ID: "leak"}, Status: tc.status}
				if tc.target != "" {
					w.Plan = &domain.ExecutionPlan{ID: "plan", TargetID: tc.target}
				}
				if _, _, err := mgr.store.CreateWorkload(ctx, w); err != nil {
					t.Fatal(err)
				}
			}
			p := activePlacement{workloadID: "leak", targetID: target.ID, acceleratorID: target.AcceleratorID, contextTokens: 99000, model: "27b"}
			mgr.activePlacements["leak"] = p
			mgr.targetActive[target.ID] = 1
			if tc.live {
				emit, stop := mgr.trackLiveProgress("leak", nil, func([]byte) error { return nil })
				defer stop()
				if err := emit([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"still writing\"}}]}\n\n")); err != nil {
					t.Fatal(err)
				}
			}
			rows, err := mgr.store.ListControllerWorkloads(ctx)
			if err != nil {
				t.Fatal(err)
			}
			mgr.reconcileActivePlacements(ctx, rows, "test_cadence", "")
			mgr.reconcileActivePlacements(ctx, nil, "test_before_full", target.ID)
			_, kept := mgr.activePlacements["leak"]
			if kept != tc.keep {
				t.Fatalf("kept=%v want=%v", kept, tc.keep)
			}
			if !tc.keep && (mgr.targetActive[target.ID] != 0 || mgr.capacityReleases.Load() != 1) {
				t.Fatalf("stale accounting not released exactly once: count=%d releases=%d", mgr.targetActive[target.ID], mgr.capacityReleases.Load())
			}
		})
	}
}

func TestPoolRuntimeUsageCrossCheck(t *testing.T) {
	for _, mode := range []string{"lower", "higher", "live", "stale", "replacement", "generation", "malformed", "unknown-busy"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			mgr, _, target, pool := overcommitFixture(t)
			adapter := NewHTTPAdapter("llama", "llama", &http.Client{Timeout: time.Second})
			mgr.RegisterAdapter(adapter)
			body := `[{"is_processing":true,"n_past":1000},{"is_processing":false,"n_past":99000}]`
			if mode == "higher" {
				body = `[{"is_processing":true,"n_past":100001}]`
			}
			if mode == "malformed" {
				body = `{"error":"unavailable"}`
			}
			if mode == "unknown-busy" {
				body = `[{"is_processing":true,"n_ctx":100000}]`
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/slots" || r.URL.Query().Get("model") != "27b" || r.Header.Get("Authorization") != "Bearer test" {
					t.Errorf("invalid runtime query: %s %s", r.URL, r.Header.Get("Authorization"))
				}
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			target.Adapter = adapter.Name()
			target.Endpoint = server.URL
			target.Authorization = "Bearer test"
			mgr.RegisterTarget(target)
			target = mgr.targetByID(target.ID)
			p := activePlacement{workloadID: "running", targetID: target.ID, acceleratorID: target.AcceleratorID, model: "27b", contextTokens: 99000, targetGeneration: mgr.targetGeneration(target.ID)}
			mgr.activePlacements[p.workloadID] = p
			mgr.observePoolRuntime(ctx, target, "27b")
			if mode == "live" {
				emit, stop := mgr.trackLiveProgress(p.workloadID, nil, func([]byte) error { return nil })
				defer stop()
				_ = emit([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n"))
			}
			mgr.placementMu.Lock()
			if mode == "stale" {
				s := mgr.poolRuntime[target.ID]
				s.at = time.Now().Add(-2 * parkInterval)
				mgr.poolRuntime[target.ID] = s
			}
			if mode == "replacement" {
				p.contextTokens--
				mgr.activePlacements[p.workloadID] = p
			}
			if mode == "generation" {
				p.targetGeneration++
				mgr.activePlacements[p.workloadID] = p
			}
			used := mgr.runtimePoolUsageLocked(target.ID, 99000)
			_, reason := mgr.poolAdmitLocked(target.ID, pool, 30000, 20000, true, "27b")
			mgr.placementMu.Unlock()
			if mode == "lower" {
				if used != 1000 || reason != "" {
					t.Fatalf("runtime usage did not free pool: used=%d reason=%q", used, reason)
				}
			} else if used != 99000 || reason == "" {
				t.Fatalf("unsafe sample lowered accounting: used=%d reason=%q", used, reason)
			}
		})
	}
}

func TestMeasuredSlotContextRejectsUnknownMeasurements(t *testing.T) {
	for _, tc := range []struct {
		body string
		used int
		ok   bool
	}{
		{`[]`, 0, true}, {`null`, 0, false}, {` null `, 0, false},
		{`[{"is_processing":false,"n_past":90000}]`, 0, true},
		{`[{"is_processing":true,"n_tokens":12}]`, 12, true},
		{`[{"is_processing":true,"n_past":0}]`, 0, true},
		{`[{"is_processing":true,"n_past":-1}]`, 0, false},
		{`[{"is_processing":true,"n_ctx":90000}]`, 0, false},
		{`[{"n_past":12}]`, 0, false},
	} {
		t.Run(tc.body, func(t *testing.T) {
			used, ok := measuredSlotContext([]byte(tc.body))
			if used != tc.used || ok != tc.ok {
				t.Fatalf("used=%d valid=%v", used, ok)
			}
		})
	}
}

func TestStreamFailurePathsReleaseBeforeRetryOrTerminal(t *testing.T) {
	for _, path := range []string{"core-restart-resume", "lease-lost", "stream-cancelled", "stream-error", "other-target-retry", "park", "cancellation", "preemption"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			var adapter Adapter = &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
			mgr, backing, w, pending := ghostPending(t, adapter)
			if path == "core-restart-resume" {
				adapter = NewHTTPAdapter("mock", "llama", &http.Client{Timeout: time.Second})
				mgr.RegisterAdapter(adapter)
			}
			r := pending.reservation
			session := newStreamSession(func([]byte) error { return nil })
			failure := error(io.ErrUnexpectedEOF)
			var leaseErr error
			switch path {
			case "core-restart-resume":
				failure = errLocalStreamFailed
			case "lease-lost":
				leaseErr = errors.New("fenced lease lost")
			case "stream-cancelled":
				session.disconnect()
			case "stream-error":
				session.delivered = true
				session.segmentDelivered = true
			case "park":
				failure = &BackendError{Retryable: true, Message: parkedMessage}
			case "cancellation":
				if err := mgr.Cancel(ctx, w.Request.ID, w.Request.OwnerID, true); err != nil {
					t.Fatal(err)
				}
			case "preemption":
				mgr.confirmReservationBackendStopped(r)
				mgr.requeueAfterReleasedAttempt(ctx, w, r, "checkpoint saved", "preempted")
			}
			if path != "cancellation" && path != "preemption" {
				_, _ = mgr.endStreamFailure(ctx, w, pending.target, r, session, adapter, nil, failure, leaseErr)
			}
			mgr.placementMu.Lock()
			_, leaked := mgr.activePlacements[w.Request.ID]
			count := mgr.targetActive[pending.target.ID]
			mgr.placementMu.Unlock()
			if leaked || count != 0 {
				t.Fatalf("%s retained ended segment before its defer: placement=%v count=%d", path, leaked, count)
			}
			// A late segment defer is harmless and cannot account a second release.
			releases := mgr.capacityReleases.Load()
			if err := mgr.releaseTarget(ctx, r); err != nil {
				t.Fatal(err)
			}
			if mgr.capacityReleases.Load() != releases {
				t.Fatal("late segment finalizer released accounting twice")
			}
			saved, err := backing.GetWorkload(ctx, w.Request.ID)
			if err != nil {
				t.Fatal(err)
			}
			switch path {
			case "park", "core-restart-resume", "other-target-retry", "preemption":
				if saved.Status != domain.WorkloadQueued {
					t.Fatalf("expected resumable queue, got %s: %s", saved.Status, saved.Error)
				}
			case "lease-lost", "stream-error":
				if saved.Status != domain.WorkloadFailed {
					t.Fatalf("expected failure, got %s", saved.Status)
				}
			case "stream-cancelled", "cancellation":
				if saved.Status != domain.WorkloadCancelled {
					t.Fatalf("expected cancellation, got %s", saved.Status)
				}
			}
		})
	}
}

func TestReconcilerDoesNotReleaseAdmissionInFlight(t *testing.T) {
	ctx := context.Background()
	mgr, _, target, _ := overcommitFixture(t)
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "admitting"}, Status: domain.WorkloadQueued}
	w, _, err := mgr.store.CreateWorkload(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	r, ok, reason, err := mgr.reserveTarget(ctx, target, w, Requirements{Model: "27b", ContextTokens: 90000})
	if err != nil || !ok {
		t.Fatalf("reserve: %v %s %v", ok, reason, err)
	}
	mgr.reconcileActivePlacements(ctx, nil, "test_before_running_cas", "")
	if _, present := mgr.activePlacements[w.Request.ID]; !present {
		t.Fatal("reconciler removed an unpublished admission")
	}
	// Once admission was published, a later nonrunning row is a genuine leak.
	mgr.placementMu.Lock()
	r.admitted = true
	mgr.placementMu.Unlock()
	mgr.mu.Lock()
	mgr.reservations[w.Request.ID] = r
	mgr.mu.Unlock()
	mgr.reconcileActivePlacements(ctx, nil, "test_ended_execution", "")
	if _, present := mgr.activePlacements[w.Request.ID]; present {
		t.Fatal("reconciler retained an ended placement")
	}
	if !mgr.placementCleanupPending(target) {
		t.Fatal("physical cleanup fence was lost")
	}
	if err := mgr.releaseTarget(ctx, r); err != nil {
		t.Fatal(err)
	}
	if mgr.placementCleanupPending(target) {
		t.Fatal("confirmed physical release left cleanup fence")
	}
}

func TestReconcilerExpiresStalledProgressButKeepsAdvancing(t *testing.T) {
	ctx := context.Background()
	for _, advance := range []bool{false, true} {
		t.Run(fmt.Sprint(advance), func(t *testing.T) {
			mgr, _, target, _ := overcommitFixture(t)
			_, _, err := mgr.store.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "stalled"}, Status: domain.WorkloadQueued})
			if err != nil {
				t.Fatal(err)
			}
			p := activePlacement{workloadID: "stalled", targetID: target.ID, contextTokens: 99000}
			mgr.activePlacements[p.workloadID] = p
			emit, stop := mgr.trackLiveProgress(p.workloadID, nil, func([]byte) error { return nil })
			defer stop()
			mgr.reconcileActivePlacements(ctx, nil, "first_sample", "")
			mgr.placementMu.Lock()
			sample := mgr.poolProgress[p.workloadID]
			sample.advancedAt = time.Now().Add(-2 * max(mgr.leaseTTL, upstreamIdleTimeout, leaseCleanupTimeout))
			mgr.poolProgress[p.workloadID] = sample
			mgr.placementMu.Unlock()
			if advance {
				_ = emit([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"new token\"}}]}\n\n"))
			}
			mgr.reconcileActivePlacements(ctx, nil, "second_sample", "")
			_, present := mgr.activePlacements[p.workloadID]
			if present != advance {
				t.Fatalf("advancing=%v kept=%v", advance, present)
			}
		})
	}
}

type placementRecheckStore struct {
	*store.MemoryStore
	reads int
}

func (s *placementRecheckStore) GetWorkload(ctx context.Context, id string) (*domain.Workload, error) {
	w, err := s.MemoryStore.GetWorkload(ctx, id)
	if id == "ending" && err == nil {
		s.reads++
		if s.reads == 1 {
			w.Status = domain.WorkloadRunning
			w.Plan = &domain.ExecutionPlan{TargetID: "triple"}
		}
	}
	return w, err
}
func TestPoolFullRechecksStoreBeforeRejection(t *testing.T) {
	ctx := context.Background()
	mgr, _, target, _ := overcommitFixture(t)
	backing := &placementRecheckStore{MemoryStore: store.NewMemoryStore()}
	mgr.store = backing
	_, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "ending"}, Status: domain.WorkloadSucceeded})
	if err != nil {
		t.Fatal(err)
	}
	mgr.activePlacements["ending"] = activePlacement{workloadID: "ending", targetID: target.ID, acceleratorID: target.AcceleratorID, model: "27b", contextTokens: 99000}
	mgr.targetActive[target.ID] = 3 // reproduce old overwritten-placement count drift too
	req := Requirements{Model: "27b", ContextTokens: 30000, OutputTokens: 10000}
	// The store still shows "ending" running: the pool is genuinely full.
	if _, ok, reason, err := mgr.reserveTarget(ctx, target, &domain.Workload{Request: domain.WorkloadRequest{ID: "next"}}, req); err != nil || ok || reason == "" {
		t.Fatalf("first attempt should be rejected while ending runs: ok=%v reason=%q err=%v", ok, reason, err)
	}
	// The next admission attempt reconciles again and frees the finished job's context.
	_, ok, reason, err := mgr.reserveTarget(ctx, target, &domain.Workload{Request: domain.WorkloadRequest{ID: "next"}}, req)
	if err != nil || !ok {
		t.Fatalf("reported full after store became idle: %s %v", reason, err)
	}
	// Store reads happen only when the pool would be reported full: one per attempt.
	if backing.reads != 2 {
		t.Fatalf("expected one read per full attempt, reads=%d", backing.reads)
	}
	if mgr.targetActive[target.ID] != 1 {
		t.Fatalf("stale target count survived repair: %d", mgr.targetActive[target.ID])
	}
	events, err := backing.ListAuditEvents(ctx, "", 100)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range events {
		if e.Type == "workload.placement_reconciled" && e.WorkloadID == "ending" && strings.Contains(string(e.Payload), "before_pool_admission") {
			found = true
		}
	}
	if !found {
		t.Fatal("missing leaked workload and path in reconciliation event")
	}
}

func TestLateFinalizerPreservesReattachedPlacement(t *testing.T) {
	ctx := context.Background()
	mgr, _, target, _ := overcommitFixture(t)
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "reattach"}}
	old, ok, reason, err := mgr.reserveTarget(ctx, target, w, Requirements{Model: "27b", ContextTokens: 20000})
	if err != nil || !ok {
		t.Fatalf("reserve: %v %s %v", ok, reason, err)
	}
	// Reconciliation can retire accounting while an old segment still holds its
	// finalizer. Reattachment publishes a different owner, even on the same lease.
	if err := mgr.store.ReleaseAcceleratorLease(ctx, old.lease.AcceleratorID, old.lease.WorkloadID, old.lease.FencingToken); err != nil {
		t.Fatal(err)
	}
	mgr.placementMu.Lock()
	mgr.removePlacementLocked(mgr.activePlacements[w.Request.ID])
	mgr.placementMu.Unlock()
	next, ok, reason, err := mgr.reserveTarget(ctx, target, w, Requirements{Model: "27b", ContextTokens: 20000})
	if err != nil || !ok {
		t.Fatalf("reattach: %v %s %v", ok, reason, err)
	}
	if err := mgr.releaseTarget(ctx, old); err != nil {
		t.Fatal(err)
	}
	p, present := mgr.activePlacements[w.Request.ID]
	if !present || p.owner != next || mgr.targetActive[target.ID] != 1 {
		t.Fatal("late finalizer removed reattached stream")
	}
	if err := mgr.releaseTarget(ctx, next); err != nil {
		t.Fatal(err)
	}
	if len(mgr.activePlacements) != 0 || mgr.targetActive[target.ID] != 0 {
		t.Fatal("reattached stream leaked its placement")
	}
}
