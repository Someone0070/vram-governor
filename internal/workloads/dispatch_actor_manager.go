package workloads

import (
	"context"
	"sync"
	"time"

	"vram-governor/internal/domain"
)

type dispatchTargetContextKey struct{}

func (m *Manager) ensureDispatchActor(target Target) {
	m.mu.Lock()
	if !m.dispatchActorConfig.Enabled || m.dispatchActorRoutes == nil {
		m.mu.Unlock()
		return
	}
	if _, ok := m.dispatchActorRoutes[target.ID]; !ok {
		m.mu.Unlock()
		return
	}
	if m.dispatchActors == nil {
		m.dispatchActors = make(map[string]*acceleratorDispatcher)
	}
	if m.dispatchActors[target.ID] != nil {
		m.mu.Unlock()
		return
	}
	cfg := m.dispatchActorConfig
	a := newAcceleratorDispatcher(target.ID, cfg, m.log, nil, func(ids []string) {
		m.asyncWG.Add(1)
		go func() { defer m.asyncWG.Done(); m.dispatchActorAdmit(target.ID, ids) }()
	})
	m.dispatchActors[target.ID] = a
	m.mu.Unlock()
}

func (m *Manager) dispatchActorAdmit(targetID string, ids []string) {
	for _, id := range ids {
		ctx := context.WithValue(m.lifecycleContext(), dispatchTargetContextKey{}, targetID)
		row, err := m.store.GetWorkload(ctx, id)
		if err == nil && row != nil && (row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting) {
			m.tryAdmit(ctx, row)
			row, err = m.store.GetWorkload(ctx, id)
		}
		m.mu.RLock()
		actor := m.dispatchActors[targetID]
		m.mu.RUnlock()
		if actor == nil {
			continue
		}
		if err != nil || row == nil || !row.Decision.Admitted {
			actor.send(JobAdmissionRejected{ID: id})
		} else {
			actor.send(JobLeaseGranted{ID: id})
		}
	}
}

func (m *Manager) syncDispatchArrival(row *domain.Workload) {
	if row == nil || row.Status != domain.WorkloadQueued && row.Status != domain.WorkloadWaiting {
		return
	}
	model := workloadModel(row)
	if row.Plan != nil && row.Plan.Model != "" {
		model = row.Plan.Model
	}
	if model == "" {
		return
	}
	for _, targetID := range m.dispatchActorTargetIDs() {
		m.sendDispatchEvent(targetID, JobArrived{ID: row.Request.ID, Model: model, EnqueuedAt: row.CreatedAt})
	}
}

func (m *Manager) sendDispatchEvent(targetID string, event DispatchEvent) {
	m.mu.RLock()
	actor := m.dispatchActors[targetID]
	m.mu.RUnlock()
	if actor != nil {
		actor.send(event)
	}
}

func (m *Manager) dispatchActorTargetIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0, len(m.dispatchActors))
	for id := range m.dispatchActors {
		ids = append(ids, id)
	}
	return ids
}

func (m *Manager) dispatchResidentModel(ctx context.Context, target Target) string {
	resident := append([]string(nil), target.ResidentModels...)
	if rows, err := m.store.ListModelResidencies(ctx); err == nil {
		for _, row := range rows {
			if row.TargetID == target.ID && row.ObservedTier == domain.ResidencyHotVRAM && !containsString(resident, row.Model) {
				resident = append(resident, row.Model)
			}
		}
	}
	if len(resident) == 1 {
		return resident[0]
	}
	return ""
}

func (m *Manager) syncDispatchActor(ctx context.Context, targetID string, rows []*domain.Workload) {
	target := m.targetByID(targetID)
	if target.ID == "" {
		return
	}
	resident := m.dispatchResidentModel(ctx, target)
	waiting := make([]JobArrived, 0)
	inflight := make([]JobArrived, 0)
	for _, row := range rows {
		if row == nil {
			continue
		}
		model := workloadModel(row)
		if row.Plan != nil && row.Plan.Model != "" {
			model = row.Plan.Model
		}
		if model != resident {
			continue
		}
		if row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting {
			waiting = append(waiting, JobArrived{ID: row.Request.ID, Model: model, EnqueuedAt: row.CreatedAt})
			continue
		}
		if row.Decision.Admitted || row.Status == domain.WorkloadRunning {
			if row.Decision.TargetID == targetID || row.Plan != nil && row.Plan.TargetID == targetID {
				lease, err := m.store.GetAcceleratorLease(ctx, target.AcceleratorID)
				if err == nil && lease != nil && lease.WorkloadID == row.Request.ID {
					inflight = append(inflight, JobArrived{ID: row.Request.ID, Model: model, EnqueuedAt: row.CreatedAt})
				}
			}
		}
	}
	m.mu.RLock()
	actor := m.dispatchActors[targetID]
	m.mu.RUnlock()
	if actor != nil {
		actor.send(DispatchRebuild{Resident: resident, Waiting: waiting, InFlight: inflight})
	}
}

func (m *Manager) startDispatchActorPoller(ctx context.Context) {
	m.loopWG.Add(1)
	go func() {
		defer m.loopWG.Done()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		inflight := map[string]bool{}
		var inflightMu sync.Mutex
		poll := func() {
			if len(m.dispatchActorTargetIDs()) == 0 {
				return
			}
			rows, err := m.listWorkloads(m.withWorkloadSnapshot(ctx))
			if err != nil {
				return
			}
			for _, id := range m.dispatchActorTargetIDs() {
				m.syncDispatchActor(ctx, id, rows)
				inflightMu.Lock()
				if inflight[id] {
					inflightMu.Unlock()
					continue
				}
				inflight[id] = true
				inflightMu.Unlock()
				go func(routeID string) {
					defer func() { inflightMu.Lock(); delete(inflight, routeID); inflightMu.Unlock() }()
					target := m.targetByID(routeID)
					model := m.dispatchResidentModel(ctx, target)
					if model == "" {
						return
					}
					slots, err := m.readRouteSlots(ctx, target, model)
					if err != nil {
						return
					}
					busy := 0
					for _, slot := range slots {
						if slot.Processing {
							busy++
						}
					}
					m.sendDispatchEvent(routeID, MetricsSample{At: time.Now().UTC(), Model: model, Slots: len(slots), Busy: busy})
				}(id)
			}
		}
		poll()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				poll()
			}
		}
	}()
}

func (m *Manager) stopDispatchActors() {
	m.mu.Lock()
	actors := m.dispatchActors
	m.dispatchActors = make(map[string]*acceleratorDispatcher)
	m.mu.Unlock()
	for _, actor := range actors {
		actor.close()
	}
}

func (m *Manager) dispatchActorOwnsTarget(target Target, model string) bool {
	m.mu.RLock()
	enabled := m.dispatchActorConfig.Enabled
	_, configured := m.dispatchActorRoutes[target.ID]
	actor := m.dispatchActors[target.ID]
	m.mu.RUnlock()
	if !enabled || !configured || actor == nil {
		return false
	}
	return m.dispatchResidentModel(m.lifecycleContext(), target) == model && model != ""
}

func (m *Manager) dispatchAdmissionTargets(targets []Target, model, forcedTarget string) []Target {
	filtered := targets[:0]
	for _, target := range targets {
		if forcedTarget != "" {
			if target.ID == forcedTarget {
				filtered = append(filtered, target)
			}
			continue
		}
		if !m.dispatchActorOwnsTarget(target, model) {
			filtered = append(filtered, target)
		}
	}
	return filtered
}
