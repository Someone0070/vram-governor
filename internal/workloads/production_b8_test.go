package workloads

import (
	"context"
	"errors"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestB8ManagerGenerationRetryWaitsForPriorSettlement(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	ctx := context.Background()
	prior, _, err := b.AllocateResidencyTransition(ctx, &domain.ResidencyTransition{ID: "unresolved-load", IdempotencyKey: "prior-generation", TargetID: target.ID, AcceleratorID: target.AcceleratorID, Model: "old", FromTier: domain.ResidencyColdDisk, ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionRunning, Reason: "workload_demand", CreatedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"new-generation", "another-generation"} {
		row, err := m.transitionModel(ctx, newAdmissionLifecycleAdapter("events"), target, "old", domain.ResidencyHotVRAM, "workload_demand", "owner", "job", key, nil)
		var blocked *ResidencyAdapterError
		if row == nil || row.ID != prior.ID || !errors.As(err, &blocked) || !blocked.IsIndeterminate() {
			t.Fatalf("retry did not wait: row=%+v err=%v", row, err)
		}
	}
	rows, err := b.ListRecoverableResidencyTransitions(ctx, target.ID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("retry piled up transitions: %d %v", len(rows), err)
	}
}

func TestB8AdapterSerializesRouterAndRetainsUnresolvedOwner(t *testing.T) {
	target := controllerTarget()
	backing := store.NewMemoryStore()
	entered, finish := make(chan struct{}), make(chan struct{})
	a := NewControllerResidencyAdapter(ControllerResidencyAdapterOptions{Store: backing, Command: func(context.Context, string, string, map[string]any, string) (map[string]any, error) {
		close(entered)
		<-finish
		return nil, errors.New("unresolved: command is still running")
	}})
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.TransitionWithIdempotency(context.Background(), target, "model", domain.ResidencyHotVRAM, "owner")
	}()
	<-entered
	if _, err := a.TransitionWithIdempotency(context.Background(), target, "other", domain.ResidencyHotVRAM, "second"); err == nil {
		t.Fatal("concurrent router load admitted")
	}
	close(finish)
	<-done
	restarted := NewControllerResidencyAdapter(ControllerResidencyAdapterOptions{Store: backing, Command: func(context.Context, string, string, map[string]any, string) (map[string]any, error) {
		t.Error("new generation dispatched before settlement")
		return nil, nil
	}})
	if _, err := restarted.TransitionWithIdempotency(context.Background(), target, "other", domain.ResidencyHotVRAM, "third"); err == nil {
		t.Fatal("restart lost unresolved router owner")
	}
	rows, err := backing.ListRecoverableResidencyTransitions(context.Background(), target.ID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("new generations allocated: %d %v", len(rows), err)
	}
}
