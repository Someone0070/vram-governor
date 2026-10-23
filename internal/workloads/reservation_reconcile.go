package workloads

import (
	"context"
	"time"

	"vram-governor/internal/domain"
)

// ReconcileAcceleratorReservations drains no work. Once a mismatched route is
// idle, it unloads its hot models through the ordinary residency transition.
func (m *Manager) ReconcileAcceleratorReservations(ctx context.Context) {
	m.mu.RLock()
	reserved := 0
	for _, reservation := range m.acceleratorReservations {
		if reservation.ReservedFor != "" && reservation.ReservedFor != "none" {
			reserved++
		}
	}
	m.mu.RUnlock()
	if reserved == 0 {
		return // nothing reserved: no residency scan on every pass
	}
	rows, err := m.store.ListModelResidencies(ctx)
	if err != nil {
		m.log.Warn("list reserved-card residencies", "error", err)
		return
	}
	for _, residency := range rows {
		if residency == nil || residency.ObservedTier != domain.ResidencyHotVRAM {
			continue
		}
		target := m.targetByID(residency.TargetID)
		class := reservationClass(target.Adapter)
		if target.ID == "" || class == "" || m.reservationBlocker(target, class) == "" || m.targetActiveCount(target.ID) > 0 || target.QueueRunning > 0 || target.QueuePending > 0 {
			continue
		}
		lifecycle, ok := m.adapterLifecycle(target.Adapter)
		if !ok {
			continue
		}
		holder := &domain.Workload{Request: domain.WorkloadRequest{ID: newID("reservation-unload"), Disruption: domain.DisruptionLocked}}
		reservation, acquired, _, reserveErr := m.reserveTarget(ctx, target, holder, Requirements{})
		if reserveErr != nil || !acquired {
			continue
		}
		_, transitionErr := m.transitionModel(ctx, lifecycle, target, residency.Model, reclaimResidencyTier(target), "accelerator_reservation", "reservation-controller", "", "reservation-unload:"+target.ID+":"+residency.Model+":"+time.Now().UTC().Format("20060102150405"), reservation.lease)
		m.releaseTarget(context.Background(), reservation)
		if transitionErr != nil {
			m.log.Warn("unload model from reserved accelerator", "target", target.ID, "model", residency.Model, "error", transitionErr)
		}
	}
}
