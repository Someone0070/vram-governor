package workloads

import (
	"strings"
	"sync"
	"time"
)

// Cache evidence belongs to a physical runtime, not to a lease or advertisement.
// Idle is measured after an authoritative reclaim, never inferred from card-wide
// telemetry or a fixed VRAM threshold. A changed process invalidates that proof.
type runtimeCacheEvidence struct {
	mu        sync.Mutex
	identity  string
	reclaimed time.Time
	worked    bool
	idle      map[string]runtimeCacheSample
	processes map[string]runtimeCacheSample
}
type runtimeCacheSample struct {
	pid  int
	used int64
	at   time.Time
}

func managedRuntimeCache(t Target) bool {
	return strings.EqualFold(t.Adapter, "comfy") && t.RuntimeProtocol == managedComfyProtocol && t.SupportsAcceleratorReclaim
}
func runtimeCacheNodeID(t Target) string {
	if t.NodeID != "" {
		return t.NodeID
	}
	return mustNodeID(t)
}
func runtimeCacheIdentity(t Target) string {
	return lifecycleRouteFingerprint(t) + "|" + strings.Join(targetAccelerators(t), ",") + "|" + t.RuntimeIdentity + "|" + t.CapabilityVersion + "|" + t.CapabilityRevision
}
func (m *Manager) cacheEvidence(t Target) *runtimeCacheEvidence {
	value, _ := m.progress.runtimeCache.LoadOrStore(t.ID, &runtimeCacheEvidence{})
	e := value.(*runtimeCacheEvidence)
	e.mu.Lock()
	if identity := runtimeCacheIdentity(t); identity != e.identity {
		e.identity, e.reclaimed, e.worked, e.idle, e.processes = identity, time.Time{}, false, nil, nil
	}
	return e // caller unlocks
}
func (m *Manager) noteRuntimeCacheWork(t Target) {
	if !managedRuntimeCache(t) {
		return
	}
	e := m.cacheEvidence(t)
	e.worked = true
	e.mu.Unlock()
}

// Beginning another command invalidates the previous success, including on
// failed or indeterminate completion. Bind process identity before dispatch.
func (m *Manager) beginRuntimeCacheReclaim(t Target) {
	if !managedRuntimeCache(t) {
		return
	}
	samples, _ := m.cacheSamples(t)
	e := m.cacheEvidence(t)
	e.processes = samples
	e.reclaimed = time.Time{}
	e.mu.Unlock()
}
func (m *Manager) noteRuntimeCacheReclaimed(t Target) {
	if !managedRuntimeCache(t) {
		return
	}
	e := m.cacheEvidence(t)
	e.reclaimed = time.Now().UTC()
	e.worked = false
	e.mu.Unlock()
}

// Require one attributed process sample on every runtime card. Multiple PIDs
// are ambiguous during process replacement, so fail closed until it settles.
func (m *Manager) cacheSamples(t Target) (map[string]runtimeCacheSample, bool) {
	value, ok := m.progress.runtimeVRAM.Load(runtimeCacheNodeID(t))
	if !ok {
		return nil, false
	}
	snapshot := value.(runtimeVRAMSnapshot)
	freshness := snapshot.cadence + runtimeFailureProbeCadence
	if snapshot.cadence <= 0 {
		freshness = m.leaseTTL
	}
	if time.Since(snapshot.at) > freshness {
		return nil, false
	}
	samples := map[string]runtimeCacheSample{}
	for _, card := range targetAccelerators(t) {
		for _, row := range snapshot.processes {
			if row.TargetID != t.ID || row.AcceleratorID != card {
				continue
			}
			if row.PID <= 0 || row.VRAMUsedMB < 0 || row.SampledAt.IsZero() || row.SampledAt.After(snapshot.at) || time.Since(row.SampledAt) > freshness {
				return nil, false
			}
			if old, exists := samples[card]; exists && old.pid != row.PID {
				return nil, false
			}
			samples[card] = runtimeCacheSample{row.PID, row.VRAMUsedMB, row.SampledAt}
		}
		if _, ok := samples[card]; !ok {
			return nil, false
		}
	}
	return samples, len(samples) > 0
}

// Called only on new telemetry. The first quiet post-reclaim observation is
// the measured idle footprint; later quiet samples may lower it, never raise it.
func (m *Manager) observeRuntimeCacheIdle(t Target) {
	if !managedRuntimeCache(t) || t.QueueRunning > 0 || m.targetActiveCount(t.ID) > 0 {
		return
	}
	samples, ok := m.cacheSamples(t)
	if !ok {
		return
	}
	e := m.cacheEvidence(t)
	defer e.mu.Unlock()
	if e.reclaimed.IsZero() || e.worked {
		return
	}
	for card, s := range samples {
		process, known := e.processes[card]
		if !known || process.pid != s.pid || !s.at.After(e.reclaimed) {
			return
		}
	}
	if e.idle == nil {
		e.idle = samples
		return
	}
	for card, s := range samples {
		if old, ok := e.idle[card]; !ok || old.pid != s.pid || s.used < old.used {
			e.idle[card] = s
		}
	}
}
func (m *Manager) runtimeCacheCold(t Target) bool {
	if !managedRuntimeCache(t) || t.QueueRunning > 0 {
		return false
	}
	samples, ok := m.cacheSamples(t)
	if !ok {
		return false
	}
	e := m.cacheEvidence(t)
	defer e.mu.Unlock()
	if e.reclaimed.IsZero() || e.worked {
		return false
	}
	for card, s := range samples {
		idle, ok := e.idle[card]
		if !ok || idle.pid != s.pid || !s.at.After(e.reclaimed) || s.used > idle.used {
			return false
		}
	}
	return true
}
func (m *Manager) runtimeCacheHot(t Target) bool {
	if !managedRuntimeCache(t) {
		return false
	}
	samples, measured := m.cacheSamples(t)
	e := m.cacheEvidence(t)
	defer e.mu.Unlock()
	if e.worked {
		return true
	}
	if !measured {
		return false
	}
	for card, s := range samples {
		idle, ok := e.idle[card]
		if ok && idle.pid == s.pid && s.at.After(e.reclaimed) && s.used > idle.used {
			return true
		}
	}
	return false
}

// RuntimeCacheReclaimSkips reports avoided command round trips. Skips do not
// allocate residency transition rows or emit per-admission audit records.
func (m *Manager) RuntimeCacheReclaimSkips() uint64 { return m.progress.runtimeCacheSkips.Load() }
