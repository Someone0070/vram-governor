package workloads

import (
	"context"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// QuerySummaries never falls back to decoding full history. Stores must implement
// selection and projection at their storage boundary.
func (m *Manager) QuerySummaries(ctx context.Context, f store.WorkloadSummaryFilter) ([]*domain.Workload, error) {
	return m.store.QueryWorkloadSummaries(ctx, f)
}
