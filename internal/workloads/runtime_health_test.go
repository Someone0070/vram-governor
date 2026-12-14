package workloads

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestPreDeliveryRequeueHasNoAttemptCap(t *testing.T) {
	adapter := &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
	adapter.start = func(context.Context, func([]byte) error) (*domain.ExecutionHandle, error) { return nil, io.EOF }
	mgr, backing, row, pending := ghostPending(t, adapter)
	row.ExecutionAttempts = 200
	row.Request.QueuePolicy = domain.QueueFailFast
	if _, err := backing.UpdateWorkload(context.Background(), row); err != nil {
		t.Fatal(err)
	}
	session := newStreamSession(func([]byte) error { return nil })
	result, err := mgr.executeStreamSegment(context.Background(), row.Request.ID, pending.target, pending.reservation, session)
	if !errors.Is(err, errStreamRetry) || result == nil || result.Status != domain.WorkloadQueued || result.Request.QueuePolicy != domain.QueueWait {
		t.Fatalf("pre-delivery attempt limit: row=%+v err=%v", result, err)
	}
	if !mgr.runtimeUnavailable(pending.target) {
		t.Fatal("failed runtime remained admissible")
	}
	assertGhostReleased(t, mgr, backing)
}

func TestUnsupportedPrefillAdapterDeliveredResetFails(t *testing.T) {
	adapter := &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
	const partial = "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n"
	adapter.start = func(_ context.Context, emit func([]byte) error) (*domain.ExecutionHandle, error) {
		if err := emit([]byte(partial)); err != nil {
			return nil, err
		}
		return nil, io.ErrUnexpectedEOF
	}
	mgr, backing, row, pending := ghostPending(t, adapter)
	output := ""
	session := newStreamSession(func(b []byte) error { output += string(b); return nil })
	result, err := mgr.executeStreamSegment(context.Background(), row.Request.ID, pending.target, pending.reservation, session)
	if err == nil || errors.Is(err, errStreamRetry) || result == nil || result.Status != domain.WorkloadFailed || output != partial {
		t.Fatalf("partial stream retried: row=%+v output=%q err=%v", result, output, err)
	}
	assertGhostReleased(t, mgr, backing)
}

func TestClientDisconnectDoesNotPoisonRuntime(t *testing.T) {
	adapter := &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
	adapter.start = func(_ context.Context, emit func([]byte) error) (*domain.ExecutionHandle, error) {
		return nil, emit([]byte("data: token\n\n"))
	}
	mgr, backing, row, pending := ghostPending(t, adapter)
	session := newStreamSession(func([]byte) error { return io.ErrClosedPipe })
	result, _ := mgr.executeStreamSegment(context.Background(), row.Request.ID, pending.target, pending.reservation, session)
	if result == nil || result.Status != domain.WorkloadCancelled || mgr.runtimeUnavailable(pending.target) {
		t.Fatalf("disconnect changed runtime health: row=%+v unavailable=%t", result, mgr.runtimeUnavailable(pending.target))
	}
	assertGhostReleased(t, mgr, backing)
}

func TestUnavailableRuntimeWaitsUntilRecovery(t *testing.T) {
	for _, maintenance := range []bool{false, true} {
		name := "discovery"
		if maintenance {
			name = "maintenance"
		}
		t.Run(name, func(t *testing.T) {
			backing := store.NewMemoryStore()
			mgr := newStreamAttachmentManager(t, backing)
			target := mgr.targetByID("llm")
			target.NodeID = "node"
			target.ID = "node-llm"
			mgr.mu.Lock()
			delete(mgr.targets, "llm")
			mgr.mu.Unlock()
			mgr.RegisterTarget(target)
			if _, err := mgr.SetModelCapacity(context.Background(), measuredCapacityWithProfile(mgr.targetByID(target.ID), "model", 2<<30, 1<<30)); err != nil {
				t.Fatal(err)
			}
			if maintenance {
				mgr.SetCalibrationHold("node", "calibration")
			} else {
				mgr.ReconcileNodeTargets("node", map[string]struct{}{})
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			row, _, err := mgr.Submit(ctx, domain.WorkloadRequest{ID: name, OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: []byte(`{"model":"model","messages":[{"role":"user","content":"hi"}],"stream":true}`)})
			if err != nil || row.Status == domain.WorkloadRunning || isTerminalWorkloadStatus(row.Status) {
				t.Fatalf("unavailable admission: row=%+v err=%v", row, err)
			}
			mgr.Start(ctx)
			done := make(chan error, 1)
			go func() {
				final, err := mgr.RunStream(ctx, row.Request.ID, func([]byte) error { return nil })
				if err == nil && final.Status != domain.WorkloadSucceeded {
					err = errors.New("stream did not succeed")
				}
				done <- err
			}()
			started := time.Now()
			if maintenance {
				mgr.SetCalibrationHold("node", "")
			} else {
				mgr.RegisterTarget(target)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				if time.Since(started) > time.Second {
					t.Fatal("recovery did not wake admission promptly")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func TestNodeIdleForCalibrationIgnoresUnassignedQueueAndRefusesAssignedAndRecentWork(t *testing.T) {
	backing := store.NewMemoryStore()
	mgr := newStreamAttachmentManager(t, backing)
	target := mgr.targetByID("llm")
	target.NodeID = "node"
	mgr.RegisterTarget(target)
	ctx := context.Background()
	if !mgr.NodeIdleForCalibration(ctx, "node", time.Now().Add(-time.Hour)) {
		t.Fatal("empty node not idle")
	}
	row := &domain.Workload{Request: domain.WorkloadRequest{ID: "queued", Adapter: "llamacpp", Payload: []byte(`{"model":"model"}`)}, Status: domain.WorkloadQueued, UpdatedAt: time.Now()}
	if _, _, err := backing.CreateWorkload(ctx, row); err != nil {
		t.Fatal(err)
	}
	if !mgr.NodeIdleForCalibration(ctx, "node", time.Now().Add(-time.Hour)) {
		t.Fatal("unassigned queued work blocked the calibration needed to serve it")
	}
	row, _ = backing.GetWorkload(ctx, "queued")
	row.Status = domain.WorkloadWaiting
	row.Decision = domain.AdmissionDecision{TargetID: "llm"}
	row.UpdatedAt = time.Now()
	if _, err := backing.UpdateWorkload(ctx, row); err != nil {
		t.Fatal(err)
	}
	if mgr.NodeIdleForCalibration(ctx, "node", time.Now().Add(-time.Hour)) {
		t.Fatal("waiting work assigned to the node allowed calibration")
	}
	row, _ = backing.GetWorkload(ctx, "queued")
	row.Status = domain.WorkloadSucceeded
	row.Plan = &domain.ExecutionPlan{TargetID: "llm"}
	row.UpdatedAt = time.Now()
	if _, err := backing.UpdateWorkload(ctx, row); err != nil {
		t.Fatal(err)
	}
	if mgr.NodeIdleForCalibration(ctx, "node", time.Now().Add(-time.Hour)) {
		t.Fatal("recent work allowed calibration")
	}
	if !mgr.NodeIdleForCalibration(ctx, "node", time.Now().Add(time.Hour)) {
		t.Fatal("old completed work blocked calibration")
	}
}

func TestNonStreamPreDeliveryRequeueHasNoAttemptCap(t *testing.T) {
	adapter := &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
	mgr, backing, row, pending := ghostPending(t, adapter)
	row.Request.InteractiveStream = false
	row.Request.QueuePolicy = domain.QueueFailFast
	row.ExecutionAttempts = 200
	if _, err := backing.UpdateWorkload(context.Background(), row); err != nil {
		t.Fatal(err)
	}
	if !mgr.retryProviderFailureAfterReservation(context.Background(), row, pending.target, pending.reservation, io.EOF) {
		t.Fatal("local failure was not retried")
	}
	saved, err := backing.GetWorkload(context.Background(), row.Request.ID)
	if err != nil || saved.Status != domain.WorkloadQueued || saved.Request.QueuePolicy != domain.QueueWait || !mgr.runtimeUnavailable(pending.target) {
		t.Fatalf("non-stream attempt limit: %+v %v", saved, err)
	}
	assertGhostReleased(t, mgr, backing)
}

func TestCalibrationRefusesAdmissionInFlight(t *testing.T) {
	mgr := newStreamAttachmentManager(t, store.NewMemoryStore())
	mgr.residencyAdmissionMu.Lock()
	idle := mgr.NodeIdleForCalibration(context.Background(), "node", time.Now().Add(-time.Hour))
	mgr.residencyAdmissionMu.Unlock()
	if idle {
		t.Fatal("in-flight lifecycle operation allowed calibration")
	}
}
