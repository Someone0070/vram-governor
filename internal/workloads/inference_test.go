package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestPhase4aUnattachedEdgeIsHeldAfterRestart(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	old := time.Now().Add(-time.Hour)
	for _, id := range []string{"edge-queued", "edge-running", "legacy"} {
		req := domain.WorkloadRequest{ID: id, OwnerID: "test-owner", PrincipalID: "test-principal", Plane: domain.PlaneOpenAI, Adapter: "mock", QueuePolicy: domain.QueueWait, Payload: json.RawMessage(`{}`), CreatedAt: old}
		if id != "legacy" {
			req.EdgeRequestID = id
		}
		status := domain.WorkloadQueued
		if id == "edge-running" {
			status = domain.WorkloadRunning
		}
		if _, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: req, Status: status, CreatedAt: old, UpdatedAt: old}); err != nil {
			t.Fatal(err)
		}
	}
	m := NewManager(quietLogger(), backing, time.Second)
	m.ConfigureInferenceRetention(time.Hour, 120*time.Second)
	m.RegisterAdapter(NewMockAdapter())
	m.Start(ctx)
	defer m.Close()
	for _, id := range []string{"edge-queued", "edge-running"} {
		row, _ := backing.GetWorkload(ctx, id)
		if row.Status == domain.WorkloadCancelled || row.Status == domain.WorkloadRunning {
			t.Fatalf("edge row not recoverable: %+v", row)
		}
	}
	row, _ := backing.GetWorkload(ctx, "legacy")
	if row.Status != domain.WorkloadCancelled {
		t.Fatalf("legacy behavior changed: %s", row.Status)
	}
	m.sweepInference(ctx, m.inference.recoveryReadyAt.Add(119*time.Second))
	row, _ = backing.GetWorkload(ctx, "edge-queued")
	if row.Status == domain.WorkloadCancelled {
		t.Fatal("cancelled before window")
	}
	m.sweepInference(ctx, m.inference.recoveryReadyAt.Add(121*time.Second))
	// The client left during the restart: the job still runs and its answer
	// waits for the client's resend.
	for _, id := range []string{"edge-queued", "edge-running"} {
		row, _ = backing.GetWorkload(ctx, id)
		if row.Status == domain.WorkloadCancelled || row.HeldUntil == nil {
			t.Fatalf("unattached %s: status=%s held=%v", id, row.Status, row.HeldUntil)
		}
	}
}

func TestPhase4aDrainDoesNotHoldEdgeAttachedAnswers(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	req := domain.WorkloadRequest{ID: "streaming", OwnerID: "owner", PrincipalID: "principal", Plane: domain.PlaneOpenAI, EdgeRequestID: "edge-a", RequestFingerprint: "same-body"}
	if _, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: req, Status: domain.WorkloadRunning, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	m.BeginDrain()
	if err := m.HoldInference(ctx, "streaming"); err != nil {
		t.Fatal(err)
	}
	if row, _ := backing.GetWorkload(ctx, "streaming"); row.HeldUntil != nil {
		t.Fatal("drain held an answer whose client is still attached through the edge")
	}
}

func TestPhase4aHeldAnswerExpiryAndConcurrentConsumption(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	now := time.Now()
	m.SetInferenceClock(func() time.Time { return now })
	req := domain.WorkloadRequest{ID: "held", OwnerID: "owner", PrincipalID: "principal", Plane: domain.PlaneOpenAI, RequestFingerprint: "body-hash"}
	row, _, _ := backing.CreateWorkload(ctx, &domain.Workload{Request: req, Status: domain.WorkloadSucceeded, CreatedAt: now, InlineOutput: json.RawMessage(`{"answer":"retained"}`)})
	if err := m.HoldInference(ctx, row.Request.ID); err != nil {
		t.Fatal(err)
	}
	done := make(chan bool, 20)
	for i := 0; i < 20; i++ {
		go func() { _, err := m.LookupInference(ctx, req, nil); done <- err == nil }()
	}
	claims := 0
	for i := 0; i < 20; i++ {
		if <-done {
			claims++
		}
	}
	if claims != 1 {
		t.Fatalf("claims=%d", claims)
	}
	req.ID = "expired"
	row, _, _ = backing.CreateWorkload(ctx, &domain.Workload{Request: req, Status: domain.WorkloadSucceeded, CreatedAt: now, InlineOutput: json.RawMessage(`{"answer":"expired"}`), StreamOutput: []byte("private stream")})
	if err := m.HoldInference(ctx, row.Request.ID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(25 * time.Hour)
	m.sweepInference(ctx, now)
	row, _ = backing.GetWorkload(ctx, "expired")
	if len(row.InlineOutput) > 0 || len(row.StreamOutput) > 0 || row.HeldUntil != nil {
		t.Fatal("expired answer was not cleared")
	}
}

func TestPhase4aTerminalReleaseToleratesOnlyRetentionDrift(t *testing.T) {
	for _, kind := range []string{"hold-before-prepare", "hold-after-prepare", "execution-drift"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			backing := store.NewMemoryStore()
			m := NewManager(quietLogger(), backing, time.Second)
			req := domain.WorkloadRequest{ID: "terminal-held", PrincipalID: "principal", OwnerID: "owner", Plane: domain.PlaneOpenAI, RequestFingerprint: "body"}
			initial, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: req, Status: domain.WorkloadRunning, CreatedAt: time.Now()})
			if err != nil {
				t.Fatal(err)
			}
			output := *initial
			output.Status = domain.WorkloadSucceeded
			output.InlineOutput = json.RawMessage(`{"answer":"finished"}`)
			if kind == "hold-before-prepare" {
				if err = m.HoldInference(ctx, req.ID); err != nil {
					t.Fatal(err)
				}
			}
			prepared, err := m.prepareTerminalWorkload(ctx, &output, "success", "")
			if err != nil {
				t.Fatal(err)
			}
			intent := &domain.AcceleratorLeaseCleanupIntent{AcceleratorID: "test-gpu", Owner: req.ID, FencingToken: 1, WorkloadID: req.ID, ExpectedWorkloadRevision: prepared.Revision, TerminalDisposition: "success", TerminalErrorCode: "terminal_success", ReleaseConfirmed: true, Attempts: 1}
			if kind == "hold-after-prepare" {
				if err = m.HoldInference(ctx, req.ID); err != nil {
					t.Fatal(err)
				}
			}
			if kind == "execution-drift" {
				row, _ := backing.GetWorkload(ctx, req.ID)
				row.Error = "different execution authority"
				if _, err = backing.UpdateWorkload(ctx, row); err != nil {
					t.Fatal(err)
				}
			}
			err = m.finalizeTerminalLeaseIntent(ctx, intent)
			if kind == "execution-drift" {
				if !errors.Is(err, store.ErrWorkloadConflict) {
					t.Fatalf("accepted execution drift: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			row, _ := backing.GetWorkload(ctx, req.ID)
			if row.Status != domain.WorkloadSucceeded || row.HeldUntil == nil || string(row.InlineOutput) != `{"answer":"finished"}` {
				t.Fatalf("terminal release lost held answer: %+v", row)
			}
		})
	}
}

func TestPhase4aShutdownPreservesAllEdgeStates(t *testing.T) {
	for _, closeOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("closeOnly=%t", closeOnly), func(t *testing.T) {
			ctx := context.Background()
			backing := store.NewMemoryStore()
			m := NewManager(quietLogger(), backing, time.Second)
			defer m.Close()
			for _, name := range []string{"queued", "waiting", "paused", "running"} {
				status := domain.WorkloadStatus(name)
				var prefix *domain.EdgeDelivered
				if name == "paused" {
					status = domain.WorkloadWaiting
					event, _ := json.Marshal(map[string]string{"content": "prefix"})
					prefix = &domain.EdgeDelivered{Events: []json.RawMessage{event}}
				}
				req := domain.WorkloadRequest{ID: name, OwnerID: "owner", PrincipalID: "principal", Plane: domain.PlaneOpenAI, EdgeRequestID: "edge-" + name, InteractiveStream: true}
				if _, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: req, Status: status, ResumeDelivered: prefix, CreatedAt: time.Now()}); err != nil {
					t.Fatal(err)
				}
			}
			if closeOnly {
				m.Close()
			} else {
				m.BeginDrain()
			}
			for _, name := range []string{"queued", "waiting", "paused", "running"} {
				row, _ := backing.GetWorkload(ctx, name)
				if err := m.HoldInference(ctx, name); err != nil {
					t.Fatal(err)
				}
				if err := m.cancelDisconnectedStream(ctx, row); err != nil {
					t.Fatal(err)
				}
				m.fail(ctx, row, "shutdown error")
				m.markStreamCancelled(name, "shutdown disconnect")
				for _, terminal := range []domain.WorkloadStatus{domain.WorkloadCancelled, domain.WorkloadFailed, domain.WorkloadRejected} {
					desired := *row
					desired.Status = terminal
					if _, err := m.replaceWorkloadCAS(ctx, &desired, workloadStatuses(row.Status), ""); !errors.Is(err, ErrDraining) {
						t.Fatalf("%s replacement: %v", name, err)
					}
					if _, err := m.mutateWorkloadCAS(ctx, name, workloadStatuses(row.Status), "", func(w *domain.Workload) error { w.Status = terminal; return nil }); !errors.Is(err, ErrDraining) {
						t.Fatalf("%s mutation: %v", name, err)
					}
				}
			}
			m.Close()
			for _, name := range []string{"queued", "waiting", "paused", "running"} {
				row, _ := backing.GetWorkload(ctx, name)
				if isTerminalWorkloadStatus(row.Status) || row.FinishedAt != nil || row.HeldUntil != nil || row.CancellationOwner != "" {
					t.Fatalf("shutdown terminalized %s: %+v", name, row)
				}
				if name == "paused" && row.ResumeDelivered == nil {
					t.Fatal("lost paused prefix")
				}
			}
			// Explicit user cancellation retains its durable owner during drain.
			if err := m.Cancel(ctx, "queued", "owner", false); err != nil {
				t.Fatal(err)
			}
			row, _ := backing.GetWorkload(ctx, "queued")
			if row.Status != domain.WorkloadCancelled {
				t.Fatalf("explicit cancellation: %+v", row)
			}
		})
	}
}

func TestPhase4aParentCancellationDrainsBeforeExecutionCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	m.Start(ctx)
	defer m.Close()
	cancel()
	select {
	case <-m.managerCtx.Done():
		if !m.Draining() {
			t.Fatal("execution cancellation preceded drain")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("parent cancellation did not stop manager work")
	}
}

func TestPhase4aShutdownCleanupDoesNotPersistTerminalContinuation(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	defer m.Close()
	row, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "edge", OwnerID: "owner", Plane: domain.PlaneOpenAI, EdgeRequestID: "request"}, Status: domain.WorkloadRunning, CreatedAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	op, _, err := backing.CreateLLMCheckpointOperation(ctx, &store.LLMCheckpointOperation{ID: "op", IdempotencyKey: "op", OwnerID: "owner", WorkloadID: "edge", WorkloadRevision: row.Revision, NodeID: "node", TargetID: "target", AcceleratorID: "gpu", Model: "model", RuntimeIdentity: "runtime", ModelFingerprint: "model-fp", ProfileFingerprint: "profile-fp", ContextFingerprint: "context-fp", ConversationID: "conversation", SlotID: 0, Generation: 1, Fence: 1, Phase: "planned", PhaseOrdinal: 1})
	if err != nil {
		t.Fatal(err)
	}
	lease := &domain.AcceleratorLease{AcceleratorID: "gpu", WorkloadID: "edge", FencingToken: 1}
	target := Target{ID: "target", NodeID: "node"}
	if _, err := m.recordCheckpointCleanupState(ctx, op.ID, "pending", nil, target, lease, "cancel", "stream disconnected"); err != nil {
		t.Fatal(err)
	}
	intent, err := backing.RecordAcceleratorLeaseCleanupIntent(ctx, &domain.AcceleratorLeaseCleanupIntent{AcceleratorID: "gpu", Owner: "edge", WorkloadID: "edge", FencingToken: 1, ExpectedWorkloadRevision: row.Revision, TerminalDisposition: "cancel", TerminalErrorCode: "terminal_cancel", ReleaseConfirmed: true, Attempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	m.BeginDrain()
	// Identical cleanup callbacks must clear even an already-recorded disposition.
	op, err = m.recordCheckpointCleanupState(ctx, op.ID, "pending", nil, target, lease, "cancel", "stream disconnected")
	if err != nil || op.CleanupTerminalDisposition != "" {
		t.Fatalf("shutdown cleanup still terminal: %+v %v", op, err)
	}
	if err := m.finalizeTerminalLeaseIntent(ctx, intent); err != nil {
		t.Fatal(err)
	}
	intents, err := backing.ListAcceleratorLeaseCleanupIntents(ctx, time.Now().Add(time.Hour), 100)
	if err != nil || len(intents) != 0 {
		t.Fatalf("shutdown carried terminal lease intent into restart: %+v %v", intents, err)
	}
	row, _ = backing.GetWorkload(ctx, "edge")
	if row.Status != domain.WorkloadRunning || row.FinishedAt != nil {
		t.Fatalf("cleanup terminalized shutdown: %+v", row)
	}
}
