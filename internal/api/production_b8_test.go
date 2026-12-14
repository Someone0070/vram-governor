package api

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestB8RouterRejectsConcurrentAndRestartLoads(t *testing.T) {
	backing := store.NewMemoryStore()
	srv := &Server{workloadStore: backing}
	var wg sync.WaitGroup
	results := make(chan *domain.NodeCommand, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			row, _, err := srv.createRouterCommand(context.Background(), &domain.NodeCommand{ID: fmt.Sprint(i), NodeID: "node", IdempotencyKey: fmt.Sprint(i), Command: "load_model", Args: map[string]any{"target_id": "split", "model": fmt.Sprint(i)}, Status: domain.NodeCommandQueued, CreatedAt: time.Now().UTC()})
			if err == nil {
				results <- row
			} else if !errors.Is(err, store.ErrNodeCommandConflict) {
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	close(results)
	if len(results) != 1 {
		t.Fatalf("admitted %d concurrent router loads", len(results))
	}
	owner := <-results
	restarted := &Server{workloadStore: backing}
	if _, _, err := restarted.createRouterCommand(context.Background(), &domain.NodeCommand{ID: "retry", NodeID: "node", IdempotencyKey: "new-generation", Command: "load_model", Args: owner.Args, Status: domain.NodeCommandQueued}); !errors.Is(err, store.ErrNodeCommandConflict) {
		t.Fatalf("restart lost router claim: %v", err)
	}
	if replay, created, err := restarted.createRouterCommand(context.Background(), owner); err != nil || created || replay.ID != owner.ID {
		t.Fatalf("exact replay lost: %+v %v", replay, err)
	}
}

func TestB8ReadKeysBindCanonicalArguments(t *testing.T) {
	a := map[string]any{"model": "qwen", "fencing_token": 1}
	same := map[string]any{"fencing_token": float64(1), "model": "qwen"}
	changed := map[string]any{"fencing_token": 2, "model": "qwen"}
	first := canonicalReadKey("progress-refresh", "node", "query_model_state", a)
	if first != canonicalReadKey("progress-refresh", "node", "query_model_state", same) {
		t.Fatal("canonical arguments lost replay identity")
	}
	if first == canonicalReadKey("progress-refresh", "node", "query_model_state", changed) {
		t.Fatal("different canonical arguments reused a read key")
	}
}

func TestB8RunningBeyondMeasuredDurationAllowsRuntimeCheck(t *testing.T) {
	backing := store.NewMemoryStore()
	srv := &Server{workloadStore: backing}
	now := time.Now().UTC()
	sent, completed := now.Add(-time.Second), now
	_, _, err := backing.CreateNodeCommand(context.Background(), &domain.NodeCommand{ID: "sample", NodeID: "node", IdempotencyKey: "sample", Command: "load_model", Status: domain.NodeCommandSucceeded, SentAt: &sent, CompletedAt: &completed})
	if err != nil {
		t.Fatal(err)
	}
	original := &domain.NodeCommand{NodeID: "node", Command: "load_model", CreatedAt: now.Add(-2 * time.Second), ExpiresAt: now.Add(time.Hour)}
	if !srv.nodeCommandOverdue(context.Background(), original) {
		t.Fatal("measured bound did not trigger runtime read")
	}
	original.CreatedAt = now
	if srv.nodeCommandOverdue(context.Background(), original) {
		t.Fatal("command checked before measured duration")
	}
}
