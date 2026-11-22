package workloads

import (
	"context"
	"time"

	"vram-governor/internal/domain"
)

// ReconcileAcceleratorReservations drains no work. Once a mismatched route is
// idle, it unloads its hot models through the ordinary residency transition.
func (m *Manager) ReconcileAcceleratorReservations(ctx context.Context) {
	if m.simpleLLMEnabled() {
		m.reconcileSimpleLLMReservationUnloads(ctx)
	}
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

func (m *Manager) reconcileSimpleLLMReservationUnloads(ctx context.Context) {
	m.mu.RLock()
	targets := make([]Target, 0, len(m.targets))
	for _, target := range m.targets {
		if target.Adapter == "llamacpp" && !target.Cloud && target.Enabled {
			targets = append(targets, target)
		}
	}
	m.mu.RUnlock()
	for _, target := range targets {
		if m.reservationBlocker(target, "llm") == "" {
			continue
		}
		m.simpleLLM.mu.Lock()
		state := m.simpleLLM.routes[target.ID]
		if state == nil {
			state = &simpleLLMRouteState{currentModel: advertisedSimpleModel(target), failedUntil: make(map[string]time.Time)}
			m.simpleLLM.routes[target.ID] = state
		}
		now := time.Now().UTC()
		if state.inFlight != 0 || !state.reservationUnloadAttempt.IsZero() && now.Sub(state.reservationUnloadAttempt) < time.Minute {
			m.simpleLLM.mu.Unlock()
			continue
		}
		models := append([]string(nil), target.ResidentModels...)
		if state.currentModel != "" && !hasExact(models, state.currentModel) {
			models = append(models, state.currentModel)
		}
		if len(models) == 0 {
			m.simpleLLM.mu.Unlock()
			continue
		}
		state.reservationUnloadAttempt = now
		m.simpleLLM.mu.Unlock()

		if m.targetActiveCount(target.ID) > 0 {
			continue
		}
		lifecycle, ok := m.adapterLifecycle(target.Adapter)
		if !ok {
			continue
		}
		holder := &domain.Workload{Request: domain.WorkloadRequest{ID: newID("reservation-unload"), Disruption: domain.DisruptionLocked}}
		reservation, acquired, _, reserveErr := m.reserveTarget(ctx, target, holder, Requirements{})
		if reserveErr != nil || !acquired {
			if reserveErr != nil {
				m.log.Warn("reserve simple llama.cpp route for reservation unload", "target", target.ID, "error", reserveErr)
			}
			continue
		}
		unloadOK := true
		for _, model := range models {
			transitionErr := lifecycle.UnloadModel(ctx, target, model)
			if transitionErr != nil {
				unloadOK = false
				m.log.Warn("unload simple llama.cpp model from reserved accelerator", "target", target.ID, "model", model, "error", transitionErr)
			} else {
				m.log.Info("unloaded simple llama.cpp model from reserved accelerator", "target", target.ID, "model", model)
			}
		}
		m.releaseTarget(context.Background(), reservation)
		m.simpleLLM.mu.Lock()
		if state := m.simpleLLM.routes[target.ID]; state != nil && unloadOK {
			state.currentModel = ""
		}
		m.simpleLLM.mu.Unlock()
	}
}
