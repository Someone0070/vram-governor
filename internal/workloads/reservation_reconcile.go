package workloads

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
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
		m.simpleLLM.mu.Unlock()
		// Ask the router what it really has loaded: a model loaded behind the
		// controller's back (autocal on a Mining-only 4090, 2026-11-22) is in
		// neither ResidentModels nor the scheduler state, so it was never freed.
		for _, model := range routerLoadedModels(ctx, target) {
			if !hasExact(models, model) {
				models = append(models, model)
			}
		}
		m.simpleLLM.mu.Lock()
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
			if transitionErr != nil && strings.Contains(transitionErr.Error(), "model is not running") {
				transitionErr = nil // already unloaded
			}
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

// routerLoadedModels lists the models a llama.cpp router reports loaded or
// loading (GET /models, status.value). Errors yield nothing.
func routerLoadedModels(ctx context.Context, target Target) []string {
	if target.Endpoint == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(target.Endpoint, "/")+"/models", nil)
	if err != nil {
		return nil
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil
	}
	defer response.Body.Close()
	var body struct {
		Data []struct {
			ID     string `json:"id"`
			Status struct {
				Value string `json:"value"`
			} `json:"status"`
		} `json:"data"`
	}
	if response.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&body) != nil {
		return nil
	}
	var loaded []string
	for _, model := range body.Data {
		if model.Status.Value == "loaded" || model.Status.Value == "loading" {
			loaded = append(loaded, model.ID)
		}
	}
	return loaded
}
