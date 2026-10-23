package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// placementOwnedBy fences segment finalizers, including retries on the same lease.
func placementOwnedBy(p activePlacement, r *targetReservation) bool {
	if p.owner != nil {
		return p.owner == r
	}
	return r != nil && p.targetID == r.targetID && (r.lease == nil || p.acceleratorID == r.lease.AcceleratorID)
}

// removePlacementLocked changes accounting exactly once. Physical lease cleanup
// remains the reservation owner's responsibility and never uses a newer lease.
func (m *Manager) removePlacementLocked(p activePlacement) bool {
	current, ok := m.activePlacements[p.workloadID]
	if !ok || current != p {
		return false
	}
	if p.owner != nil {
		p.owner.placementReleased = true
	}
	delete(m.activePlacements, p.workloadID)
	if pass := m.admissionEFT.Load(); pass != nil {
		passKey := admissionRouteModelKey{p.targetID, p.model}
		// Placement lifecycle methods hold placementMu; route scoring takes this
		// cache mutex before reading its per-pass inventory.
		pass.mu.Lock()
		if pass.counts[passKey] > 0 {
			pass.counts[passKey]--
		}
		for i, active := range pass.active[passKey] {
			if active.workloadID == p.workloadID {
				pass.active[passKey] = append(pass.active[passKey][:i], pass.active[passKey][i+1:]...)
				if i < len(pass.remaining[passKey]) {
					pass.remaining[passKey] = append(pass.remaining[passKey][:i], pass.remaining[passKey][i+1:]...)
				}
				break
			}
		}
		pass.mu.Unlock()
	}
	m.asyncRuns.Delete(p.workloadID)
	delete(m.poolProgress, p.workloadID)
	delete(m.poolRuntime, p.targetID)
	m.clearParkHoldLocked(p.targetID, p.workloadID)
	m.targetReleasedAt[p.targetID] = time.Now()
	m.capacityReleases.Add(1)
	remaining := 0
	for _, active := range m.activePlacements {
		if active.targetID == p.targetID {
			remaining++
		}
	}
	if remaining > 0 {
		m.targetActive[p.targetID] = remaining
	} else {
		delete(m.targetActive, p.targetID)
		delete(m.targetLeases, p.targetID)
		delete(m.parkHolds, p.targetID)
	}
	return true
}

// reconcileActivePlacements uses the controller's unfinished-work scan. Terminal
// rows absent from that scan are looked up by ID, bounded by owned placements.
// Store calls are outside manager/placement locks; deletion is fenced by the
// exact placement snapshot and reservation pointer.
func (m *Manager) reconcileActivePlacements(ctx context.Context, rows []*domain.Workload, path, targetID string) {
	m.placementMu.Lock()
	placements := make([]activePlacement, 0, len(m.activePlacements))
	for _, p := range m.activePlacements {
		if targetID == "" || p.targetID == targetID {
			placements = append(placements, p)
		}
	}
	m.placementMu.Unlock()
	byID := make(map[string]*domain.Workload, len(rows))
	for _, w := range rows {
		byID[w.Request.ID] = w
	}
	for _, p := range placements {
		w := byID[p.workloadID]
		if w != nil && w.Status == domain.WorkloadRunning && w.Plan != nil && w.Plan.TargetID == p.targetID {
			continue
		}
		current, err := m.store.GetWorkload(ctx, p.workloadID)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			continue
		}
		w = current
		if w != nil && w.Status == domain.WorkloadRunning && w.Plan != nil && w.Plan.TargetID == p.targetID {
			continue
		}
		leaseMismatch := false
		if w != nil && w.Status == domain.WorkloadRunning {
			m.placementMu.Lock()
			var expected *domain.AcceleratorLease
			if p.owner != nil && p.owner.lease != nil {
				copy := *p.owner.lease
				expected = &copy
			}
			m.placementMu.Unlock()
			if expected != nil {
				actual, leaseErr := m.store.GetAcceleratorLease(ctx, expected.AcceleratorID)
				leaseMismatch = errors.Is(leaseErr, store.ErrNotFound) || leaseErr == nil && (actual == nil || actual.FencingToken != expected.FencingToken || actual.WorkloadID != expected.WorkloadID)
			}
		}
		m.placementMu.Lock()
		if m.placementProgressLiveLocked(p, time.Now()) {
			m.placementMu.Unlock()
			continue
		}
		active, ok := m.activePlacements[p.workloadID]
		if !ok || active != p {
			m.placementMu.Unlock()
			continue
		}
		if p.owner != nil && !p.owner.admitted && !p.owner.released && !p.owner.backendStopConfirmed && (w == nil || !isTerminalWorkloadStatus(w.Status)) {
			// Admission publishes placement before its running CAS. An in-flight Start
			// or unconfirmed Cancel also keeps physical capacity fenced.
			m.placementMu.Unlock()
			continue
		}
		removed := m.removePlacementLocked(p)
		m.placementMu.Unlock()
		if !removed {
			continue
		}
		status := "missing"
		owner := ""
		reason := "not_running"
		if w != nil {
			status = string(w.Status)
			owner = w.Request.OwnerID
			if isTerminalWorkloadStatus(w.Status) {
				reason = "terminal"
			} else if w.Status == domain.WorkloadRunning {
				reason = "different_target"
				if leaseMismatch {
					reason = "different_lease"
				}
			}
		}
		m.log.Warn("released leaked context pool placement", "workload_id", p.workloadID, "target_id", p.targetID, "path", path, "reason", reason, "status", status)
		m.audit(ctx, owner, p.workloadID, "workload.placement_reconciled", "warn", map[string]any{"workload_id": p.workloadID, "target_id": p.targetID, "path": path, "reason": reason, "status": status})
		m.recordTraceRelease(ctx, p.workloadID)
	}
}

type poolRuntimeUsage struct {
	used       int
	at         time.Time
	generation uint64
	model      string
	placements map[string]activePlacement
}

// observePoolRuntime samples llama.cpp outside admission locks. A sample only
// applies to the exact set of placements and target generation it observed.
func (m *Manager) observePoolRuntime(ctx context.Context, target Target, model string) {
	m.mu.RLock()
	adapter, _ := m.adapters[target.Adapter].(*HTTPAdapter)
	generation := m.targetGenerations[target.ID]
	m.mu.RUnlock()
	if adapter == nil || adapter.kind != "llama" || target.Endpoint == "" {
		return
	}
	if _, pooled := modelPool(target, model); !pooled {
		return
	}
	m.placementMu.Lock()
	placements := map[string]activePlacement{}
	for id, p := range m.activePlacements {
		if p.targetID == target.ID {
			if p.model != model {
				m.placementMu.Unlock()
				return
			}
			if _, live := m.LiveProgress(id); live {
				m.placementMu.Unlock()
				return
			}
			placements[id] = p
		}
	}
	cached, ok := m.poolRuntime[target.ID]
	m.placementMu.Unlock()
	if len(placements) == 0 || ok && cached.generation == generation && cached.model == model && time.Since(cached.at) <= parkInterval && samePoolPlacements(placements, cached.placements) {
		return
	}
	queryCtx, cancel := leaseCleanupContext(ctx)
	defer cancel()
	body, status, _, err := adapter.request(queryCtx, "GET", strings.TrimRight(target.Endpoint, "/")+"/slots?model="+url.QueryEscape(model), target.Authorization, nil)
	if err != nil || status != 200 {
		return
	}
	used, valid := measuredSlotContext(body)
	if !valid || !m.targetFenceMatches(target, generation) {
		return
	}
	m.placementMu.Lock()
	currentPlacements := map[string]activePlacement{}
	for id, p := range m.activePlacements {
		if p.targetID == target.ID {
			currentPlacements[id] = p
		}
	}
	if !samePoolPlacements(currentPlacements, placements) {
		m.placementMu.Unlock()
		return
	}
	if m.poolRuntime == nil {
		m.poolRuntime = map[string]poolRuntimeUsage{}
	}
	m.poolRuntime[target.ID] = poolRuntimeUsage{used: used, at: time.Now(), generation: generation, model: model, placements: placements}
	m.placementMu.Unlock()
}

func samePoolPlacements(a, b map[string]activePlacement) bool {
	if len(a) != len(b) {
		return false
	}
	for id, p := range a {
		if b[id] != p {
			return false
		}
	}
	return true
}

func measuredSlotContext(body []byte) (int, bool) {
	var slots []struct {
		Processing *bool `json:"is_processing"`
		Past       *int  `json:"n_past"`
		Tokens     *int  `json:"n_tokens"`
	}
	if json.Unmarshal(body, &slots) != nil || strings.TrimSpace(string(body)) == "null" {
		return 0, false
	}
	used := 0
	for _, s := range slots {
		if s.Processing == nil {
			return 0, false
		}
		if !*s.Processing {
			continue
		}
		n := s.Past
		if n == nil {
			n = s.Tokens
		}
		if n == nil || *n < 0 || *n > int(^uint(0)>>1)-used {
			return 0, false
		}
		used += *n
	}
	return used, true
}

// runtimePoolUsageLocked never lowers a live stream's accounting. Unknown,
// outdated and changed-placement snapshots leave controller usage unchanged.
func (m *Manager) runtimePoolUsageLocked(targetID string, used int) int {
	sample, ok := m.poolRuntime[targetID]
	if !ok || time.Since(sample.at) > parkInterval || sample.used >= used {
		return used
	}
	placements := map[string]activePlacement{}
	for id, p := range m.activePlacements {
		if p.targetID != targetID {
			continue
		}
		if _, live := m.LiveProgress(id); live {
			return used
		}
		placements[id] = p
	}
	if !samePoolPlacements(placements, sample.placements) {
		return used
	}
	for _, p := range placements {
		if p.targetGeneration != sample.generation {
			return used
		}
	}
	m.log.Warn("context pool runtime accounting discrepancy", "target_id", targetID, "path", "pool_admission", "controller_tokens", used, "runtime_tokens", sample.used)
	m.traceWrite(func(ctx context.Context) {
		m.audit(ctx, "", "", "workload.pool_accounting_discrepancy", "warn", map[string]any{"target_id": targetID, "path": "pool_admission", "controller_tokens": used, "runtime_tokens": sample.used})
	})
	return sample.used
}

type poolRecheckKey struct{}

// Accounting can be repaired before an uncertain backend stop is confirmed.
// Keep that physical reservation fenced without charging its old context pool.
func (m *Manager) placementCleanupPending(target Target) bool {
	m.mu.RLock()
	reservations := make([]*targetReservation, 0, len(m.reservations))
	for _, r := range m.reservations {
		reservations = append(reservations, r)
	}
	m.mu.RUnlock()
	m.placementMu.Lock()
	defer m.placementMu.Unlock()
	for _, r := range reservations {
		if r.placementReleased && !r.released && (r.targetID == target.ID || r.lease != nil && r.lease.AcceleratorID == target.AcceleratorID) {
			return true
		}
	}
	return false
}

type placementProgressSample struct {
	owner      *targetReservation
	targetID   string
	progress   LiveProgressSnapshot
	advancedAt time.Time
}

// Called with placementMu. Use the existing execution silence window, including
// prompt progress; a stale progress-table entry alone must not keep a leak alive.
func (m *Manager) placementProgressLiveLocked(p activePlacement, now time.Time) bool {
	progress, ok := m.LiveProgress(p.workloadID)
	if !ok {
		delete(m.poolProgress, p.workloadID)
		return false
	}
	if m.poolProgress == nil {
		m.poolProgress = map[string]placementProgressSample{}
	}
	previous, seen := m.poolProgress[p.workloadID]
	if !seen || previous.owner != p.owner || previous.targetID != p.targetID ||
		progress.Tokens > previous.progress.Tokens || progress.PromptProcessed > previous.progress.PromptProcessed || progress.PromptTotal != previous.progress.PromptTotal {
		m.poolProgress[p.workloadID] = placementProgressSample{owner: p.owner, targetID: p.targetID, progress: progress, advancedAt: now}
		return true
	}
	return now.Sub(previous.advancedAt) <= max(m.leaseTTL, upstreamIdleTimeout, leaseCleanupTimeout)
}
