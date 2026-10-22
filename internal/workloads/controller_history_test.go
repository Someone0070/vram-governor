package workloads

import (
	"context"
	"fmt"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type transitionEvidenceSpy struct {
	store.WorkloadStore
	rows int
}

func (s *transitionEvidenceSpy) ListTargetResidencyTransitions(ctx context.Context, target, model string) ([]*domain.ResidencyTransition, error) {
	rows, err := s.WorkloadStore.ListTargetResidencyTransitions(ctx, target, model)
	s.rows += len(rows)
	return rows, err
}

func TestProgressAndRuntimeRecoveryUseBoundedTransitionEvidence(t *testing.T) {
	backing := store.NewMemoryStore()
	ctx := context.Background()
	now := time.Now().UTC()
	for i := 0; i < 5000; i++ {
		end := now.Add(time.Duration(i) * time.Second)
		start := end.Add(-time.Second)
		if i < 5000-store.DurationEvidenceSamples {
			start = end.Add(-time.Hour)
		}
		id := fmt.Sprint(i)
		_, _, err := backing.CreateResidencyTransition(ctx, &domain.ResidencyTransition{ID: id, IdempotencyKey: id, TargetID: "target", Model: "model", FromTier: domain.ResidencyColdDisk, ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionSucceeded, CreatedAt: end, StartedAt: &start, FinishedAt: &end})
		if err != nil {
			t.Fatal(err)
		}
	}
	spy := &transitionEvidenceSpy{WorkloadStore: backing}
	manager := NewManager(quietLogger(), spy, time.Second)
	defer manager.Close()
	if got := manager.progressLoadReclaim(ctx, "model", []Target{{ID: "target"}}, false); got != time.Second {
		t.Fatalf("progress=%s", got)
	}
	if spy.rows != store.DurationEvidenceSamples {
		t.Fatalf("progress read %d rows", spy.rows)
	}
	spy.rows = 0
	if got, err := manager.runtimeRecoveryWindow(ctx, "target", "model"); err != nil || got != time.Second {
		t.Fatalf("recovery=%s %v", got, err)
	}
	if spy.rows != store.DurationEvidenceSamples {
		t.Fatalf("runtime recovery read %d rows", spy.rows)
	}
}
