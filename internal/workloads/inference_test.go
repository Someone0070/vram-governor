package workloads

import (
	"context"
	"encoding/json"
	"errors"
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
