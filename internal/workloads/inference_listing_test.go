package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// Embedding the required interface deliberately hides optional InferenceRetention.
type retentionFallbackCounter struct {
	store.WorkloadStore
	gets, lists, queries, bytes int
}

func (s *retentionFallbackCounter) GetWorkload(ctx context.Context, id string) (*domain.Workload, error) {
	s.gets++
	return s.WorkloadStore.GetWorkload(ctx, id)
}
func (s *retentionFallbackCounter) ListWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	s.lists++
	return s.WorkloadStore.ListWorkloads(ctx)
}
func (s *retentionFallbackCounter) QueryWorkloadSummaries(ctx context.Context, f store.WorkloadSummaryFilter) ([]*domain.Workload, error) {
	s.queries++
	rows, err := s.WorkloadStore.QueryWorkloadSummaries(ctx, f)
	b, _ := json.Marshal(rows)
	s.bytes += len(b)
	return rows, err
}
func TestInferenceFallbacksBoundBodiesWith5000History(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	now := time.Now().UTC()
	for i := 0; i < 5000; i++ {
		_, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(i), Payload: json.RawMessage("{\"prompt\":\"" + strings.Repeat("x", 2048) + "\"}")}, Status: domain.WorkloadSucceeded, StreamOutput: []byte(strings.Repeat("x", 2048))})
		if err != nil {
			t.Fatal(err)
		}
	}
	future, past := now.Add(time.Hour), now.Add(-time.Hour)
	for id, until := range map[string]*time.Time{"future": &future, "expired": &past} {
		if _, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: id}, Status: domain.WorkloadSucceeded, HeldUntil: until, InlineOutput: json.RawMessage("{\"large\":true}")}); err != nil {
			t.Fatal(err)
		}
	}
	s := &retentionFallbackCounter{WorkloadStore: backing}
	m := NewManager(quietLogger(), s, time.Second)
	defer m.Close()
	count, err := m.HeldInferenceCount(ctx)
	if err != nil || count != 1 {
		t.Fatalf("count=%d err=%v", count, err)
	}
	if s.gets != 0 || s.lists != 0 || s.queries != 1 || s.bytes > 10000 {
		t.Fatalf("count inventory decoded history: %+v", s)
	}
	m.sweepInference(ctx, now)
	if s.gets != 1 || s.lists != 0 || s.queries != 2 || s.bytes > 20000 {
		t.Fatalf("sweep hydrated unrelated bodies: %+v", s)
	}
	expired, err := backing.GetWorkload(ctx, "expired")
	if err != nil || expired.HeldUntil != nil || len(expired.InlineOutput) != 0 {
		t.Fatalf("expiry behavior changed: %+v %v", expired, err)
	}
}
