package workloads

import (
	"context"
	"strings"
	"time"
)

// RuntimeVRAMObservation binds a measured process allocation to one runtime,
// model and physical card. Card-wide totals are not process attribution.
type RuntimeVRAMObservation struct {
	TargetID      string    `json:"target_id"`
	AcceleratorID string    `json:"accelerator_id"`
	Model         string    `json:"model"`
	PID           int       `json:"pid"`
	VRAMUsedMB    int64     `json:"vram_used_mb"`
	SampledAt     time.Time `json:"sampled_at"`
}
type runtimeVRAMSnapshot struct {
	at        time.Time
	cadence   time.Duration
	processes []RuntimeVRAMObservation
}

func (m *Manager) ObserveRuntimeVRAM(node string, rows []RuntimeVRAMObservation) {
	now := time.Now().UTC()
	snapshot := runtimeVRAMSnapshot{at: now, processes: append([]RuntimeVRAMObservation(nil), rows...)}
	if previous, ok := m.progress.runtimeVRAM.Load(node); ok {
		snapshot.cadence = now.Sub(previous.(runtimeVRAMSnapshot).at)
	}
	m.progress.runtimeVRAM.Store(node, snapshot)
	for _, target := range m.Targets() {
		if runtimeCacheNodeID(target) == node {
			m.observeRuntimeCacheIdle(target)
		}
	}
	m.signal()
}
func vramAdvertisementNeedsProof(t Target) bool {
	return strings.EqualFold(t.Adapter, "speech") || strings.EqualFold(t.Adapter, "comfy")
}
func (m *Manager) residentOccupiesCard(ctx context.Context, t Target, model string) bool {
	if model == "runtime-cache" && managedRuntimeCache(t) {
		return m.runtimeCacheHot(t)
	}
	if !vramAdvertisementNeedsProof(t) {
		return true
	}
	value, ok := m.progress.runtimeVRAM.Load(mustNodeID(t))
	if !ok {
		return false
	}
	snapshot := value.(runtimeVRAMSnapshot)
	reclaimed := time.Time{}
	if value, ok := m.progress.runtimeReclaimed.Load(t.ID); ok {
		reclaimed = value.(time.Time)
		if !snapshot.at.After(reclaimed) {
			return false
		}
	}
	freshness := snapshot.cadence + runtimeFailureProbeCadence
	if snapshot.cadence <= 0 {
		freshness = m.leaseTTL
	} // no telemetry cadence yet
	if time.Since(snapshot.at) > freshness {
		return false
	}
	required := int64(0)
	if capacity, err := m.capacityForModel(ctx, t, model); err == nil {
		required = capacity.ModelBytes
	}
	if required <= 0 && t.StandaloneVRAMVerified {
		required, _ = checkedMiBToBytes(t.StandaloneVRAMMB, "measured runtime footprint")
	}
	if required <= 0 {
		return false
	} // no model footprint measurement
	for _, card := range targetAccelerators(t) {
		used := int64(0)
		pids := map[int]bool{}
		for _, p := range snapshot.processes {
			if p.TargetID != t.ID || p.AcceleratorID != card || p.Model != model || p.PID <= 0 || p.VRAMUsedMB < 0 || p.SampledAt.IsZero() || !p.SampledAt.After(reclaimed) || time.Since(p.SampledAt) > freshness || p.SampledAt.After(snapshot.at) {
				continue
			}
			if !pids[p.PID] {
				bytes, err := checkedMiBToBytes(p.VRAMUsedMB, "process VRAM")
				if err != nil {
					return false
				}
				used, err = addCapacityBytes(used, bytes)
				if err != nil {
					return false
				}
				pids[p.PID] = true
			}
		}
		if used < required {
			return false
		}
	}
	return len(targetAccelerators(t)) > 0
}
