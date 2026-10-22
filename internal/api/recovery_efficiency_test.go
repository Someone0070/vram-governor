package api

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

type recoveryEfficiencyStore struct {
	*store.MemoryStore
	reads              atomic.Int32
	calls, rows, bytes int
}

func (s *recoveryEfficiencyStore) GetNodeCommand(ctx context.Context, id string) (*domain.NodeCommand, error) {
	s.reads.Add(1)
	return s.MemoryStore.GetNodeCommand(ctx, id)
}
func (s *recoveryEfficiencyStore) ListNodeCommands(context.Context, string, int) ([]*domain.NodeCommand, error) {
	return nil, fmt.Errorf("full history is forbidden")
}
func (s *recoveryEfficiencyStore) ListNodeCommandRecovery(ctx context.Context, node, parent string) ([]*domain.NodeCommand, error) {
	s.calls++
	rows, err := s.MemoryStore.ListNodeCommandRecovery(ctx, node, parent)
	s.rows += len(rows)
	body, _ := json.Marshal(rows)
	s.bytes += len(body)
	return rows, err
}

func TestAuthoritativeRecoveryReadsOnlyLinkedCommands(t *testing.T) {
	for _, history := range []int{0, 50000} {
		t.Run(fmt.Sprint(history), func(t *testing.T) {
			ctx := context.Background()
			b := &recoveryEfficiencyStore{MemoryStore: store.NewMemoryStore()}
			now := time.Now().UTC()
			for i := 0; i < history; i++ {
				id := fmt.Sprint(i)
				if _, _, err := b.CreateNodeCommand(ctx, &domain.NodeCommand{ID: id, IdempotencyKey: id, NodeID: "node", Command: "load_model", Status: domain.NodeCommandSucceeded, CreatedAt: now, CompletedAt: &now}); err != nil {
					t.Fatal(err)
				}
			}
			original := &domain.NodeCommand{ID: "original", IdempotencyKey: "original-key", NodeID: "node", Command: "read_state", Status: domain.NodeCommandSent, Uncertain: true, CreatedAt: now, ExpiresAt: now.Add(time.Minute), Args: wsproto.CanonicalResidencyCommandArgs("target", "qwen", "runtime", "v1", "r1", "query", 1)}
			s := &Server{workloadStore: b, commandSecret: []byte("test-secret")}
			query, err := s.issueAuthoritativeQuery(ctx, original)
			if err != nil {
				t.Fatal(err)
			}
			query.Status = domain.NodeCommandSucceeded
			query.Result = json.RawMessage("{}")
			query.CompletedAt = &now
			if _, err := b.CompareAndSwapNodeCommandRevision(ctx, query, query.Revision, query.Attempts, false, domain.NodeCommandQueued); err != nil {
				t.Fatal(err)
			}
			// A malformed observation returns immediately, proving reconciliation uses
			// the linked query without depending on network timing or full history.
			if _, err := s.reconcileUncertainNodeCommand(ctx, original); err == nil {
				t.Fatal("invalid observation accepted")
			}
			if b.calls != 2 || b.rows != 1 || b.bytes > 4096 {
				t.Fatalf("history=%d recovery calls=%d rows=%d bytes=%d", history, b.calls, b.rows, b.bytes)
			}
		})
	}
}

func TestRecoveryOverdueTimestampCannotEraseRTTBackoff(t *testing.T) {
	b := &recoveryEfficiencyStore{MemoryStore: store.NewMemoryStore()}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{workloadStore: b, recoveryCtx: ctx, nodeRecoveryTimers: map[string]*nodeRecoveryTimer{}}
	defer func() {
		cancel()
		s.recoveryLifecycleMu.Lock()
		s.recoveryClosed = true
		s.nodeRecoveryMu.Lock()
		for id, entry := range s.nodeRecoveryTimers {
			if entry.timer.Stop() {
				s.recoveryWG.Done()
			}
			delete(s.nodeRecoveryTimers, id)
		}
		s.nodeRecoveryMu.Unlock()
		s.recoveryLifecycleMu.Unlock()
		s.recoveryWG.Wait()
	}()
	now := time.Now().UTC()
	start := now.Add(-time.Second)
	due := now.Add(-time.Minute)
	if _, _, err := b.CreateNodeCommand(ctx, &domain.NodeCommand{ID: "rtt", IdempotencyKey: "rtt", NodeID: "node", Command: wsproto.CommandStatus, Status: domain.NodeCommandSucceeded, CreatedAt: start, SentAt: &start, CompletedAt: &now}); err != nil {
		t.Fatal(err)
	}
	row, _, err := b.CreateNodeCommand(ctx, &domain.NodeCommand{ID: "uncertain", IdempotencyKey: "uncertain", NodeID: "node", Command: "checkpoint_save", Status: domain.NodeCommandSent, Uncertain: true, CreatedAt: due, ExpiresAt: due, RecoveryNextAt: &due, RecoveryAttempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	if delay := s.nodeRecoveryDelay(ctx, row); delay != 2*time.Second {
		t.Fatalf("measured retry delay=%s", delay)
	}
	s.scheduleNodeRecoveryWithDelay(row.ID, time.Second)
	reads := b.reads.Load()
	for i := 0; i < 100; i++ {
		s.scheduleNodeRecoveryWithDelay(row.ID, time.Second)
	}
	if b.reads.Load() != reads {
		t.Fatal("duplicate recovery notifications touched the store")
	}
	time.Sleep(50 * time.Millisecond)
	if b.reads.Load() != reads {
		t.Fatalf("overdue row triggered a tight retry: %d extra reads", b.reads.Load()-reads)
	}
	s.nodeRecoveryMu.Lock()
	n := len(s.nodeRecoveryTimers)
	s.nodeRecoveryMu.Unlock()
	if n != 1 {
		t.Fatalf("timer ownership=%d", n)
	}
}
