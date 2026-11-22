package store

import (
	"context"
	"vram-governor/internal/domain"
)

// StartupWorkloadStore excludes terminal history before decoding. Terminal rows
// with durable cancellation or budget custody still require startup repair.
type StartupWorkloadStore interface {
	ListStartupWorkloads(context.Context) ([]*domain.Workload, error)
}

const startupWorkloadsQuery = `SELECT body FROM workloads WHERE status IN ('queued','waiting','pending_approval','running') OR ((COALESCE(body->>'budget_cleanup_token', '') <> '' OR COALESCE(body->>'budget_settlement_pending', '') = 'true' OR COALESCE(body->>'cancellation_owner', '') <> '') IS TRUE) ORDER BY created_at`

func (m *MemoryStore) ListStartupWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	return m.listFilteredWorkloads(ctx, func(w *domain.Workload) bool {
		return controllerWorkload(w) || w.CancellationOwner != ""
	})
}

func (p *PostgresWorkloadStore) ListStartupWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	return p.listFilteredWorkloads(ctx, startupWorkloadsQuery)
}
