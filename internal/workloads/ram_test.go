package workloads

import (
	"context"
	"encoding/json"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// A demand history reader must never fall back to the legacy full-table API.
type ramBoundedStore struct {
	*store.MemoryStore
	t     *testing.T
	now   time.Time
	pages int
}

func (s *ramBoundedStore) ListWorkloads(context.Context) ([]*domain.Workload, error) {
	s.t.Fatal("RAM demand scanned all workload history")
	return nil, nil
}
func (s *ramBoundedStore) ListTracePage(ctx context.Context, since, until time.Time, cursor store.TraceCursor, limit int) ([]store.TraceRow, error) {
	s.pages++
	if since.IsZero() || since.Before(s.now.Add(-ramHistoryWindow)) || until.After(s.now) || limit <= 0 || limit > 500 {
		s.t.Fatalf("unbounded history read: %v %v %d", since, until, limit)
	}
	return s.MemoryStore.ListTracePage(ctx, since, until, cursor, limit)
}

func TestRAMHintsUseBoundedHistoryAndAccountParkedKV(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	backing := &ramBoundedStore{MemoryStore: store.NewMemoryStore(), t: t, now: now}
	m := NewManager(quietLogger(), backing, time.Second)
	defer m.Close()
	m.RegisterAdapter(NewMockAdapter())
	m.RegisterTarget(Target{ID: "route", NodeID: "node", Adapter: "mock", Enabled: true, AcceleratorID: "node-gpu0", Models: []string{"big", "idle"}})
	for i, at := range []time.Time{now.Add(-3 * time.Minute), now.Add(-time.Minute)} {
		finished := at.Add(time.Second)
		_, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: string(rune('a' + i)), Payload: json.RawMessage(`{"model":"big"}`)}, Status: domain.WorkloadSucceeded, CreatedAt: at, StartedAt: &at, FinishedAt: &finished, Plan: &domain.ExecutionPlan{TargetID: "route", Model: "big"}})
		if err != nil {
			t.Fatal(err)
		}
	}
	row := &domain.Workload{Request: domain.WorkloadRequest{ID: "paused", Payload: json.RawMessage(`{"model":"big"}`)}, Status: domain.WorkloadWaiting, CreatedAt: now.Add(-time.Hour), Plan: nil}
	if _, _, err := backing.CreateWorkload(ctx, row); err != nil {
		t.Fatal(err)
	}
	if err := backing.RecordTraceAdmission(ctx, "paused", store.TraceReservation{AdmittedAt: now.Add(-time.Minute), TargetID: "route", Model: "big"}); err != nil {
		t.Fatal(err)
	}
	session := newStreamSession(nil)
	session.poolPaused = true
	session.forwardedTokens = 100
	m.mu.Lock()
	m.streamSessions["paused"] = session
	m.mu.Unlock()
	m.planner.mu.Lock()
	m.planner.capRecords = []capability.Record{{Load: &capability.LoadObservation{NodeID: "node", TargetID: "route", Model: "big", Outcome: "loaded", Config: capability.Config{Context: 100}, Buffers: map[string]capability.Buffers{"gpu": {KV: 10}}, Cards: []string{"node-gpu0"}, Identity: capability.Identity{GGUF: capability.File{Size: 20 << 30}}}}}
	m.planner.mu.Unlock()
	hints, err := m.RAMHints(ctx, now, nil)
	if err != nil {
		t.Fatal(err)
	}
	hint := hints["node"]
	if backing.pages == 0 || len(hint.Ranked) != 2 || hint.Ranked[0].Model != "big" || hint.ParkedKVBytes != 10<<20 || hint.ParkedKVUnknown {
		t.Fatalf("hint=%+v pages=%d", hint, backing.pages)
	}
	m.planner.mu.Lock()
	m.planner.capRecords = nil
	m.planner.mu.Unlock()
	hints, err = m.RAMHints(ctx, now, nil)
	if err != nil || !hints["node"].ParkedKVUnknown {
		t.Fatalf("unmeasured parked KV assumed zero: %+v err=%v", hints, err)
	}
}

type ramSinceStore struct {
	*store.MemoryStore
	sinces []time.Time
}

func (s *ramSinceStore) ListTracePage(ctx context.Context, since, until time.Time, cursor store.TraceCursor, limit int) ([]store.TraceRow, error) {
	if cursor == (store.TraceCursor{}) {
		s.sinces = append(s.sinces, since)
	}
	return s.MemoryStore.ListTracePage(ctx, since, until, cursor, limit)
}

// Each RAM hint tick reads only rows finished since the previous tick and
// keeps the earlier history in memory: re-reading the whole window every 3 s
// used 77% of the controller's CPU in production.
func TestRAMHintsReadHistoryIncrementally(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	backing := &ramSinceStore{MemoryStore: store.NewMemoryStore()}
	m := NewManager(quietLogger(), backing, time.Second)
	defer m.Close()
	m.RegisterAdapter(NewMockAdapter())
	m.RegisterTarget(Target{ID: "route", NodeID: "node", Adapter: "mock", Enabled: true, AcceleratorID: "node-gpu0", Models: []string{"big"}})
	if _, err := m.RAMHints(ctx, now, nil); err != nil {
		t.Fatal(err)
	}
	later := now.Add(3 * time.Second)
	if _, err := m.RAMHints(ctx, later, nil); err != nil {
		t.Fatal(err)
	}
	if len(backing.sinces) != 2 || !backing.sinces[1].Equal(now) {
		t.Fatalf("second tick did not resume from the first: %v", backing.sinces)
	}
}
