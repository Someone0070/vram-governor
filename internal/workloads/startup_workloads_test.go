package workloads

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type startupInventoryStore struct {
	*store.MemoryStore
	full, selected, reads atomic.Int64
	legacy                bool
}

func (s *startupInventoryStore) ListWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	s.full.Add(1)
	return s.MemoryStore.ListWorkloads(ctx)
}
func (s *startupInventoryStore) ListStartupWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	s.reads.Add(1)
	var rows []*domain.Workload
	var err error
	if s.legacy {
		rows, err = s.ListWorkloads(ctx)
	} else {
		rows, err = s.MemoryStore.ListStartupWorkloads(ctx)
	}
	s.selected.Add(int64(len(rows)))
	return rows, err
}
func startupHistoryFixture(tb testing.TB) *startupInventoryStore {
	tb.Helper()
	s := &startupInventoryStore{MemoryStore: store.NewMemoryStore()}
	for i := 0; i < 5000; i++ {
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("history-%d", i)}, Status: domain.WorkloadSucceeded, StreamOutput: []byte(strings.Repeat("x", 16<<10))}
		if _, _, err := s.CreateWorkload(context.Background(), w); err != nil {
			tb.Fatal(err)
		}
	}
	if _, _, err := s.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: "queued", Recoverable: true}, Status: domain.WorkloadQueued}); err != nil {
		tb.Fatal(err)
	}
	return s
}
func TestManagerStartupDecodesBoundedHistory(t *testing.T) {
	s := startupHistoryFixture(t)
	m := NewManager(quietLogger(), s, time.Second)
	m.Start(context.Background())
	m.Close()
	if s.full.Load() != 0 || s.reads.Load() != 1 || s.selected.Load() != 1 {
		t.Fatalf("startup reads=%d selected=%d full=%d", s.reads.Load(), s.selected.Load(), s.full.Load())
	}
}

// Profile the old startup scan and its filtered replacement against identical
// persisted history: go test -run ^$ -bench BenchmarkStartupRecoveryHistory
// -benchtime=1x -memprofile=<path> -o <temporary test binary>.
func BenchmarkStartupRecoveryHistory(b *testing.B) {
	for _, legacy := range []bool{true, false} {
		name := "filtered"
		if legacy {
			name = "full-history"
		}
		b.Run(name, func(b *testing.B) {
			s := startupHistoryFixture(b)
			s.legacy = legacy
			runtime.GC()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m := NewManager(quietLogger(), s, time.Second)
				m.Start(context.Background())
				m.Close()
			}
			b.StopTimer()
			b.ReportMetric(float64(s.selected.Load())/float64(b.N), "rows/startup")
		})
	}
}
