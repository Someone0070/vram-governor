package workloads

import (
	"sort"
	"strings"
	"sync"
	"time"
)

// Cache evidence belongs to a physical runtime, not to a lease or advertisement.
// A successful authoritative reclaim binds a measured process footprint. Later
// quiet samples lower that bound; card totals never establish it. A changed
// process invalidates the proof.
type runtimeCacheEvidence struct {
	mu                              sync.Mutex
	identity                        string
	reclaimed                       time.Time
	worked                          bool
	idle                            map[string]runtimeCacheSample
	processes                       map[string]runtimeCacheSample
	skipped, issued                 uint64
	lastSkipReason, lastIssueReason string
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
	// The authoritative result proves the cache was freed. Bind the fresh
	// pre-command footprint now: waiting for a later collector scan allows
	// admissions to reset reclaimed forever while the agent reuses its scan.
	for card, sample := range e.processes {
		idle, ok := e.idle[card]
		if !ok || idle.pid != sample.pid || sample.used < idle.used {
			if e.idle == nil {
				e.idle = map[string]runtimeCacheSample{}
			}
			e.idle[card] = sample
		}
	}
	e.mu.Unlock()
}

// Require one attributed process sample on every runtime card. Multiple PIDs
// are ambiguous during process replacement, so fail closed until it settles.
func (m *Manager) cacheSamples(t Target) (map[string]runtimeCacheSample, bool) {
	samples, reason := m.cacheSamplesReason(t)
	return samples, reason == ""
}

func (m *Manager) cacheSamplesReason(t Target) (map[string]runtimeCacheSample, string) {
	value, ok := m.progress.runtimeVRAM.Load(runtimeCacheNodeID(t))
	if !ok {
		return nil, "telemetry_missing"
	}
	snapshot := value.(runtimeVRAMSnapshot)
	freshness := snapshot.cadence + runtimeFailureProbeCadence
	if snapshot.cadence <= 0 {
		freshness = m.leaseTTL
	}
	if time.Since(snapshot.at) > freshness {
		return nil, "snapshot_stale"
	}
	samples := map[string]runtimeCacheSample{}
	for _, card := range targetAccelerators(t) {
		for _, row := range snapshot.processes {
			// A process may touch additional cards outside this target's route.
			if row.TargetID != t.ID || row.AcceleratorID != card {
				continue
			}
			switch {
			case row.PID <= 0 || row.VRAMUsedMB < 0:
				return nil, "sample_invalid:" + card
			case row.SampledAt.IsZero():
				return nil, "sample_time_missing:" + card
			case row.SampledAt.After(snapshot.at):
				return nil, "sample_after_snapshot:" + card
			case time.Since(row.SampledAt) > snapshot.sampleFreshness(row, freshness):
				return nil, "sample_stale:" + card
			}
			if old, exists := samples[card]; exists && old.pid != row.PID {
				return nil, "multiple_pids:" + card
			}
			samples[card] = runtimeCacheSample{row.PID, row.VRAMUsedMB, row.SampledAt}
		}
		if _, ok := samples[card]; !ok {
			return nil, "card_sample_missing:" + card
		}
	}
	if len(samples) == 0 {
		return nil, "target_cards_missing"
	}
	return samples, ""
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
	cold, _, _ := m.runtimeCacheDecision(t)
	return cold
}
func (m *Manager) runtimeCacheDecision(t Target) (bool, bool, string) {
	if !managedRuntimeCache(t) {
		return false, false, "unmanaged_runtime"
	}
	if t.QueueRunning > 0 {
		return false, true, "work_active"
	}
	samples, reason := m.cacheSamplesReason(t)
	e := m.cacheEvidence(t)
	defer e.mu.Unlock()
	if e.worked {
		return false, true, "work_since_reclaim"
	}
	if reason != "" {
		return false, false, reason
	}
	// Hot evidence on any owned card remains useful even while a reclaim
	// is pending or another card has no idle baseline yet.
	for card, sample := range samples {
		idle, known := e.idle[card]
		if known && idle.pid == sample.pid && sample.at.After(e.reclaimed) && sample.used > idle.used {
			return false, true, "above_idle_baseline:" + card
		}
	}
	if e.reclaimed.IsZero() {
		return false, false, "successful_reclaim_missing"
	}
	reusedScan := false
	for _, card := range targetAccelerators(t) {
		sample := samples[card]
		idle, ok := e.idle[card]
		if !ok {
			return false, false, "idle_baseline_missing:" + card
		}
		if idle.pid != sample.pid {
			return false, false, "pid_changed:" + card
		}
		// The exact scan bound to the successful command may still be
		// cached by the agent. It cannot demonstrate a new allocation.
		reclaimedSample, bound := e.processes[card]
		if bound && reclaimedSample.pid == sample.pid && sample.at.Equal(reclaimedSample.at) && sample.used == reclaimedSample.used {
			reusedScan = true
			continue
		}
		if sample.used > idle.used {
			return false, true, "above_idle_baseline:" + card
		}
	}
	if reusedScan {
		return true, false, "reclaimed_scan_unchanged"
	}
	return true, false, "reclaimed_at_or_below_idle"
}
func (m *Manager) runtimeCacheHot(t Target) bool {
	_, hot, _ := m.runtimeCacheDecision(t)
	return hot
}

// RuntimeCacheEvidence exposes the same decisions used by admission. It contains
// process evidence only, never route fingerprints or endpoint credentials.
func (m *Manager) RuntimeCacheEvidence() []map[string]any {
	result := []map[string]any{}
	for _, t := range m.Targets() {
		if !managedRuntimeCache(t) {
			continue
		}
		cold, hot, reason := m.runtimeCacheDecision(t)
		samples, sampleReason := m.cacheSamplesReason(t)
		export := func(rows map[string]runtimeCacheSample) map[string]any {
			view := map[string]any{}
			for card, row := range rows {
				view[card] = map[string]any{"pid": row.pid, "vram_used_mb": row.used, "sampled_at": row.at}
			}
			return view
		}
		e := m.cacheEvidence(t)
		view := map[string]any{"target_id": t.ID, "accelerator_ids": targetAccelerators(t), "last_reclaim": e.reclaimed, "work_since_reclaim": e.worked, "idle_baseline": export(e.idle), "reclaim_samples": export(e.processes), "latest_samples": export(samples), "cold": cold, "hot": hot, "reason": reason, "sample_reason": sampleReason, "reclaims_skipped": e.skipped, "reclaims_issued": e.issued, "last_skip_reason": e.lastSkipReason, "last_issue_reason": e.lastIssueReason}
		e.mu.Unlock()
		if value, ok := m.progress.runtimeVRAM.Load(runtimeCacheNodeID(t)); ok {
			snapshot := value.(runtimeVRAMSnapshot)
			view["snapshot_at"], view["snapshot_cadence"] = snapshot.at, snapshot.cadence.String()
			rows := []RuntimeVRAMObservation{}
			for _, row := range snapshot.processes {
				if row.TargetID == t.ID {
					rows = append(rows, row)
				}
			}
			view["latest_processes"] = rows
		}
		result = append(result, view)
	}
	sort.Slice(result, func(i, j int) bool { return result[i]["target_id"].(string) < result[j]["target_id"].(string) })
	return result
}

// RuntimeCacheReclaimSkips reports avoided command round trips. Skips do not
// allocate residency transition rows or emit per-admission audit records.
func (m *Manager) RuntimeCacheReclaimSkips() uint64 { return m.progress.runtimeCacheSkips.Load() }

// Every skip records the same evidence decision exposed by the planner. Counts
// belong to the target for the manager lifetime, even if its runtime is replaced.
func (m *Manager) skipRuntimeCacheReclaim(t Target) (bool, string) {
	cold, _, reason := m.runtimeCacheDecision(t)
	if cold {
		e := m.cacheEvidence(t)
		e.skipped++
		e.lastSkipReason = reason
		e.mu.Unlock()
		m.progress.runtimeCacheSkips.Add(1)
	}
	return cold, reason
}

func (m *Manager) noteRuntimeCacheReclaimIssued(t Target, reason string) {
	e := m.cacheEvidence(t)
	e.issued++
	e.lastIssueReason = reason
	e.mu.Unlock()
}
