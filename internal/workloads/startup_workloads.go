package workloads

import (
	"context"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func (m *Manager) startupWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	if backing, ok := m.store.(store.StartupWorkloadStore); ok {
		return backing.ListStartupWorkloads(ctx)
	}
	// Compatibility stores already provide the filtered controller inventory.
	return m.store.ListControllerWorkloads(ctx)
}
