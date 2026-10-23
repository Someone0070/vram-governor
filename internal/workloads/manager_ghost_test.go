package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type ghostStreamAdapter struct {
	*MockAdapter
	start func(context.Context, func([]byte) error) (*domain.ExecutionHandle, error)
}

func (a *ghostStreamAdapter) StartStream(ctx context.Context, _ domain.WorkloadRequest, _ *domain.ExecutionPlan, _ Target, emit func([]byte) error) (*domain.ExecutionHandle, error) {
	return a.start(ctx, emit)
}

type ghostLiveAdapter struct {
	*ghostStreamAdapter
	observe func() (Observation, error)
}

func (a *ghostLiveAdapter) StartStreamLive(ctx context.Context, req domain.WorkloadRequest, plan *domain.ExecutionPlan, target Target, emit func([]byte) error) (*domain.ExecutionHandle, error) {
	return a.StartStream(ctx, req, plan, target, emit)
}
func (a *ghostLiveAdapter) Observe(context.Context, domain.WorkloadRequest, *domain.ExecutionPlan, *domain.ExecutionHandle, Target) (Observation, error) {
	return a.observe()
}

func ghostPending(t *testing.T, adapter Adapter) (*Manager, *store.MemoryStore, *domain.Workload, *pendingStream) {
	t.Helper()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Minute)
	t.Cleanup(mgr.Close)
	mgr.RegisterAdapter(adapter)
	mgr.RegisterTarget(Target{ID: "ghost-target", Adapter: adapter.Name(), AcceleratorID: "ghost-gpu", Slots: 1, Enabled: true})
	row, _, err := mgr.Submit(context.Background(), domain.WorkloadRequest{ID: "ghost", OwnerID: "u", Adapter: adapter.Name(), InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: json.RawMessage("{}")})
	if err != nil || row.Status != domain.WorkloadRunning {
		t.Fatalf("admission: row=%+v err=%v", row, err)
	}
	mgr.mu.Lock()
	pending := mgr.pendingStreams[row.Request.ID]
	delete(mgr.pendingStreams, row.Request.ID)
	mgr.stopPendingStreamTimer(pending)
	mgr.mu.Unlock()
	if pending == nil {
		t.Fatal("no pending stream")
	}
	return mgr, backing, row, pending
}

func assertGhostReleased(t *testing.T, mgr *Manager, backing *store.MemoryStore) {
	t.Helper()
	mgr.placementMu.Lock()
	active, placements, leases := mgr.targetActive["ghost-target"], len(mgr.activePlacements), len(mgr.targetLeases)
	mgr.placementMu.Unlock()
	mgr.mu.RLock()
	reservations := len(mgr.reservations)
	mgr.mu.RUnlock()
	lease, err := backing.GetAcceleratorLease(context.Background(), "ghost-gpu")
	if active != 0 || placements != 0 || leases != 0 || reservations != 0 || lease != nil || !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("ghost retained capacity: active=%d placements=%d leases=%d reservations=%d lease=%+v err=%v", active, placements, leases, reservations, lease, err)
	}
}

func TestStreamErrorsLeaveNoGhost(t *testing.T) {
	for _, live := range []bool{false, true} {
		for _, mode := range []string{"empty", "refused", "partial", "client-write", "client-context", "client-before-start", "terminal-failure"} {
			if !live && mode == "terminal-failure" {
				continue
			}
			t.Run(fmt.Sprintf("live=%t/%s", live, mode), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				base := &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
				base.start = func(_ context.Context, emit func([]byte) error) (*domain.ExecutionHandle, error) {
					if mode == "refused" {
						return nil, errors.New("dial tcp: connect: connection refused")
					}
					if mode == "client-before-start" {
						t.Fatal("disconnected client reached backend")
					}
					h := &domain.ExecutionHandle{ExternalID: "backend-run"}
					if mode == "partial" || mode == "client-write" || mode == "terminal-failure" {
						if err := emit([]byte("data: partial\n\n")); err != nil {
							return h, err
						}
					}
					if mode == "client-context" {
						cancel()
					}
					if live {
						return h, nil
					}
					return h, io.ErrUnexpectedEOF
				}
				var adapter Adapter = base
				if live {
					adapter = &ghostLiveAdapter{ghostStreamAdapter: base, observe: func() (Observation, error) {
						if mode == "terminal-failure" {
							return Observation{Status: domain.WorkloadFailed, Error: "router stopped"}, nil
						}
						return Observation{}, io.EOF
					}}
				}
				mgr, backing, row, pending := ghostPending(t, adapter)
				if mode == "client-before-start" {
					cancel()
				}
				session := newStreamSession(func([]byte) error {
					if mode == "client-write" {
						return io.ErrClosedPipe
					}
					return nil
				})
				result, err := mgr.executeStreamSegment(ctx, row.Request.ID, pending.target, pending.reservation, session)
				if err == nil {
					t.Fatal("stream unexpectedly succeeded")
				}
				saved, getErr := backing.GetWorkload(context.Background(), row.Request.ID)
				if getErr != nil {
					t.Fatal(getErr)
				}
				want := domain.WorkloadFailed
				switch mode {
				case "empty", "refused":
					want = domain.WorkloadQueued
				case "client-write", "client-context", "client-before-start":
					want = domain.WorkloadCancelled
				}
				if saved.Status != want || result == nil || result.Status != want {
					t.Fatalf("result=%+v saved=%+v err=%v want=%s", result, saved, err, want)
				}
				if (mode == "empty" || mode == "refused") && !errors.Is(err, errStreamRetry) {
					t.Fatalf("empty stream lost attached retry: %v", err)
				}
				assertGhostReleased(t, mgr, backing)
			})
		}
	}
}

func TestHTTPStreamRetriesWithSameAttachedClient(t *testing.T) {
	var requests atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, `{"data":[{"id":"model"}]}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if requests.Add(1) == 1 {
			return
		}
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer backend.Close()
	backing := store.NewMemoryStore()
	mgr := newStreamAttachmentManager(t, backing)
	target := mgr.targetByID("llm")
	target.Endpoint = backend.URL
	mgr.RegisterTarget(target)
	if _, err := mgr.SetModelCapacity(context.Background(), measuredCapacityWithProfile(mgr.targetByID("llm"), "model", 2<<30, 1<<30)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	mgr.Start(ctx)
	row, _, err := mgr.Submit(ctx, domain.WorkloadRequest{ID: "attached-retry", OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: json.RawMessage("{\"model\":\"model\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],\"stream\":true}")})
	if err != nil {
		t.Fatal(err)
	}
	var output strings.Builder
	row, err = mgr.RunStream(ctx, row.Request.ID, func(chunk []byte) error { _, err := output.Write(chunk); return err })
	if err != nil || row.Status != domain.WorkloadSucceeded || requests.Load() != 2 || strings.Count(output.String(), "answer") != 1 || !strings.Contains(output.String(), "[DONE]") {
		t.Fatalf("attached retry: row=%+v requests=%d output=%q err=%v", row, requests.Load(), output.String(), err)
	}
}

func TestRestartCancelsOnlyOrphanedQueuedOpenAIJobs(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Minute)
	defer mgr.Close()
	old := mgr.startedAt.Add(-time.Minute)
	fresh := mgr.startedAt.Add(time.Second)
	for _, plane := range []domain.Plane{domain.PlaneOpenAI, domain.PlaneAPI, domain.PlaneComfy, domain.PlaneAgent, domain.PlaneCreatorStudio} {
		for _, status := range []domain.WorkloadStatus{domain.WorkloadQueued, domain.WorkloadWaiting} {
			for _, stream := range []bool{false, true} {
				id := fmt.Sprintf("%s/%s/%t", plane, status, stream)
				claim, allowed, _, err := backing.ReserveBudgetClaim(ctx, "principal", id, 10, 1000, id)
				if err != nil || !allowed {
					t.Fatalf("claim: %+v %v", claim, err)
				}
				_, _, err = backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: id, Plane: plane, InteractiveStream: stream}, Status: status, CreatedAt: old, UpdatedAt: old, BudgetReservationToken: claim.OwnershipToken, BudgetReservationAttempt: claim.Attempt})
				if err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	_, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "fresh", Plane: domain.PlaneOpenAI}, Status: domain.WorkloadQueued, CreatedAt: fresh, UpdatedAt: fresh})
	if err != nil {
		t.Fatal(err)
	}
	// Keep admission out of this startup reconciliation assertion.
	mgr.reconcileMu.Lock()
	mgr.Start(ctx)
	rows, err := backing.ListWorkloads(ctx)
	mgr.reconcileMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.Request.Plane == domain.PlaneOpenAI && row.Request.ID != "fresh" {
			if row.Status != domain.WorkloadCancelled || row.FinishedAt == nil || row.Error != "controller restarted; the client's connection is gone" || row.Decision.Blocker != row.Error || row.BudgetReservationToken != "" {
				t.Fatalf("orphan not settled: %+v", row)
			}
		} else if isTerminalWorkloadStatus(row.Status) || (row.Request.ID != "fresh" && row.BudgetReservationToken == "") {
			t.Fatalf("polling or current-process job changed: %+v", row)
		}
	}
	claims, err := backing.ListBudgetReservations(ctx, "principal")
	if err != nil {
		t.Fatal(err)
	}
	for _, claim := range claims {
		if strings.HasPrefix(claim.WorkloadID, "openai/") && claim.Status == domain.BudgetReserved {
			t.Fatalf("orphan budget held: %+v", claim)
		}
	}
}

func TestExecutionWatchdogReleasesGhostAndPreservesLife(t *testing.T) {
	for _, life := range []string{"none", "released-reservation", "attached-empty", "attached-partial", "missing-backend", "recent", "session-progress", "async-run", "backend-run"} {
		t.Run(life, func(t *testing.T) {
			adapter := &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
			mgr, backing, row, pending := ghostPending(t, adapter)
			now := time.Now().UTC()
			row.UpdatedAt = now.Add(-time.Hour)
			started := row.UpdatedAt
			row.StartedAt = &started
			if life == "recent" {
				row.UpdatedAt = now
			}
			row, err := mgr.replaceWorkloadCAS(context.Background(), row, workloadStatuses(domain.WorkloadRunning), "")
			if err != nil {
				t.Fatal(err)
			}
			if life == "released-reservation" {
				if err := mgr.releaseTarget(context.Background(), pending.reservation); err != nil {
					t.Fatal(err)
				}
			}
			if life == "missing-backend" {
				httpAdapter := NewHTTPAdapter("mock", "llama", nil)
				mgr.RegisterAdapter(httpAdapter)
				mgr.rememberReservationBackend(pending.reservation, httpAdapter, pending.target, &domain.ExecutionHandle{ExternalID: "http-run-gone"})
			}
			if life == "attached-empty" || life == "attached-partial" {
				session := newStreamSession(func([]byte) error { return nil })
				session.delivered = life == "attached-partial"
				mgr.streamSessions[row.Request.ID] = session
			}
			if life == "session-progress" {
				session := newStreamSession(func([]byte) error { return nil })
				session.lastActivity = now
				mgr.streamSessions[row.Request.ID] = session
			}
			if life == "async-run" || life == "backend-run" {
				httpAdapter := NewHTTPAdapter("mock", "llama", nil)
				handle := &domain.ExecutionHandle{ExternalID: "http-run-alive"}
				httpAdapter.runs[handle.ExternalID] = &httpRun{progress: &streamProgress{}}
				if life == "async-run" {
					mgr.rememberAsyncRun(row.Request.ID, httpAdapter, handle)
				} else {
					mgr.RegisterAdapter(httpAdapter)
					mgr.rememberReservationBackend(pending.reservation, httpAdapter, pending.target, handle)
				}
			}
			mgr.reconcileRunningGhosts(context.Background(), []*domain.Workload{row}, now)
			saved, err := backing.GetWorkload(context.Background(), row.Request.ID)
			if err != nil {
				t.Fatal(err)
			}
			if life == "none" || life == "released-reservation" || life == "missing-backend" || life == "attached-empty" || life == "attached-partial" {
				want := domain.WorkloadCancelled
				if life == "attached-empty" {
					want = domain.WorkloadQueued
				}
				if life == "attached-partial" {
					want = domain.WorkloadFailed
				}
				if saved.Status != want {
					t.Fatalf("watchdog left ghost: %+v", saved)
				}
				assertGhostReleased(t, mgr, backing)
			} else if saved.Status != domain.WorkloadRunning {
				t.Fatalf("watchdog killed live execution: %+v", saved)
			}
		})
	}
}

func TestRestartOrphanBudgetReleaseRetriesWithoutAdmission(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	claim, allowed, _, err := backing.ReserveBudgetClaim(ctx, "principal", "orphan-budget", 10, 100, "orphan-attempt")
	if err != nil || !allowed {
		t.Fatalf("claim: %+v %v", claim, err)
	}
	_, _, err = backing.CreateWorkload(ctx, &domain.Workload{
		Request: domain.WorkloadRequest{ID: "orphan-budget", Plane: domain.PlaneOpenAI},
		Status:  domain.WorkloadWaiting, CreatedAt: time.Now().Add(-time.Minute),
		BudgetReservationToken: claim.OwnershipToken, BudgetReservationAttempt: claim.Attempt, BudgetReservationCents: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	failing := &budgetIntentFailureStore{WorkloadStore: backing, releaseFailures: 1}
	mgr := NewManager(quietLogger(), failing, time.Minute)
	defer mgr.Close()
	mgr.reconcileMu.Lock()
	mgr.Start(ctx)
	row, _ := backing.GetWorkload(ctx, "orphan-budget")
	if row.Status != domain.WorkloadWaiting || row.BudgetCleanupToken != claim.OwnershipToken {
		mgr.reconcileMu.Unlock()
		t.Fatalf("failed release lost retry custody: %+v", row)
	}
	if !mgr.cancelOrphanedOpenAI(ctx, row) {
		mgr.reconcileMu.Unlock()
		t.Fatal("orphan was admitted")
	}
	row, _ = backing.GetWorkload(ctx, row.Request.ID)
	mgr.reconcileMu.Unlock()
	if row.Status != domain.WorkloadCancelled || row.BudgetReservationToken != "" || row.BudgetCleanupToken != "" || row.BudgetSettlementPending {
		t.Fatalf("retry did not release orphan claim: %+v", row)
	}
	claims, _ := backing.ListBudgetReservations(ctx, "principal")
	if len(claims) != 1 || claims[0].Status != domain.BudgetReleased {
		t.Fatalf("claim was charged instead of released: %+v", claims)
	}
}
