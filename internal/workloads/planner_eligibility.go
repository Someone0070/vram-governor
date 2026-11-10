package workloads

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

type removedPlannerCandidate = planner.CandidateRemoval

type plannerEligibleCandidate struct {
	ID    string `json:"id"`
	Model string `json:"model"`
}
type plannerQueuedModel struct {
	Model   string `json:"model"`
	Jobs    int    `json:"jobs"`
	Running int    `json:"running"`
}

type plannerCandidateStatus struct {
	Candidates   []plannerEligibleCandidate `json:"eligible_candidates"`
	QueuedModels []plannerQueuedModel       `json:"queued_models"`
	Total        int                        `json:"candidates_total"`
	Eligible     int                        `json:"candidates_eligible"`
	Removed      []removedPlannerCandidate  `json:"removed"`
}

// Demand is target-specific where placement/eligibility is known. Unassigned
// runtime work conservatively protects every compatible installation.
func runtimeDemand(s planner.Snapshot, p planner.Placement) bool {
	for _, j := range s.Jobs {
		if j.Model != p.Model {
			continue
		}
		if j.PlacementID != "" {
			if j.PlacementID == p.ID {
				return true
			}
			continue
		}
		if j.TargetID != "" {
			if j.TargetID == p.ID {
				return true
			}
			continue
		}
		if j.EligibleTargets != nil {
			if containsString(j.EligibleTargets, p.ID) {
				return true
			}
			continue
		}
		return true
	}
	return false
}

// Idle installations outside live control are background allocations, not
// placements to unload. Reserve unexplained telemetry once per card, after
// crediting attributed reclaimable allocations; never multiply it by the
// number of registered runtimes. FreeMiB already excludes this footprint.
func (m *Manager) plannerBackgroundSnapshot(s planner.Snapshot) planner.Snapshot {
	s = planner.Canonical(s)
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	background := map[string]bool{}
	idleIDs := map[string]bool{}
	measured := m.plannerProcessMemory()
	for _, p := range s.Candidates {
		t := m.targetByID(p.ID)
		if p.RuntimeClass != "" && !m.plannerPlacementLiveLocked(p) && !runtimeDemand(s, p) && t.Active == 0 && t.QueueRunning == 0 && t.QueuePending == 0 {
			idleIDs[p.ID] = true
			for _, id := range p.Cards {
				background[p.NodeID+"/"+id] = true
			}
		}
	}
	keep := make([]planner.Placement, 0, len(s.Placements))
	for _, p := range s.Placements {
		t := m.targetByID(p.ID)
		if p.RuntimeClass != "" && !m.plannerPlacementLiveLocked(p) && !runtimeDemand(s, p) && t.Active == 0 && t.QueueRunning == 0 && t.QueuePending == 0 {
			for _, id := range p.Cards {
				background[p.NodeID+"/"+id] = true
			}
			continue
		}
		keep = append(keep, p)
	}
	for ni := range s.Nodes {
		n := &s.Nodes[ni]
		for ci := range n.Cards {
			c := &n.Cards[ci]
			if !background[n.ID+"/"+c.ID] {
				continue
			}
			reclaimable := 0.0
			for _, p := range keep {
				if p.NodeID != n.ID || !containsString(p.Cards, c.ID) || !m.plannerPlacementLiveLocked(p) {
					continue
				}
				allocation := measured.ByTarget[p.ID][c.ID]
				// Exact measured buffers are a fallback when process telemetry is absent.
				if _, known := measured.ByTarget[p.ID]; !known {
					allocation = p.VRAMMiB[c.ID]
					if d, ok := p.Memory[c.ID]; ok {
						allocation = max(allocation, d.Mean)
					}
					t := m.targetByID(p.ID)
					if t.StandaloneVRAMVerified {
						allocation = max(allocation, float64(t.StandaloneVRAMMB)/float64(len(p.Cards)))
					}
				}
				reclaimable += allocation
			}
			idleMeasured := 0.0
			for id := range idleIDs {
				idleMeasured += measured.ByTarget[id][c.ID]
			}
			reclaimable += measured.Yielding[c.ID]
			c.ReservedMiB = min(c.TotalMiB, max(c.ReservedMiB, idleMeasured, max(0, c.TotalMiB-c.FreeMiB-reclaimable)))
			// The synthetic holder added for the removed installation is not a lease.
			for _, old := range s.Placements {
				if old.ID == c.Holder && old.RuntimeClass != "" && !runtimeDemand(s, old) {
					c.Holder = ""
				}
			}
		}
	}
	s.Placements = keep
	return s
}

func candidateMemoryReason(s planner.Snapshot, p planner.Placement) string {
	for _, n := range s.Nodes {
		if n.ID != p.NodeID {
			continue
		}
		for _, c := range n.Cards {
			if !containsString(p.Cards, c.ID) {
				continue
			}
			need := p.VRAMMiB[c.ID]
			if d, ok := p.Memory[c.ID]; ok {
				need = max(need, d.Mean)
			}
			if c.ReservedMiB > 0 && need > c.CapacityMiB() {
				return fmt.Sprintf("%s needs %.1f MiB; %.1f MiB available after %.1f MiB measured unreclaimable allocation", c.ID, need, c.CapacityMiB(), c.ReservedMiB)
			}
		}
	}
	return ""
}

func (m *Manager) recordCandidateStatusLocked(status plannerCandidateStatus) {
	sort.Slice(status.Removed, func(i, j int) bool {
		a, b := status.Removed[i], status.Removed[j]
		if a.Model != b.Model {
			return a.Model < b.Model
		}
		if a.ID != b.ID {
			return a.ID < b.ID
		}
		return a.Reason < b.Reason
	})
	// Counts and numeric explanations can change while the removed set is
	// identical. Log only a change in removed model/placement identities.
	removedKey := func(rows []removedPlannerCandidate) string {
		ids := make([]string, 0, len(rows))
		for _, r := range rows {
			ids = append(ids, r.Model+"/"+r.ID)
		}
		sort.Strings(ids)
		return plannerFactDigest(ids)
	}
	if removedKey(status.Removed) != removedKey(m.planner.candidateStatus.Removed) {
		m.log.Warn("planner candidates filtered", "candidates_total", status.Total, "candidates_eligible", status.Eligible, "removed", status.Removed)
	}
	m.planner.candidateStatus = status
}

func (m *Manager) filterPlannerCandidates(s planner.Snapshot) planner.Snapshot {
	s = m.plannerBackgroundSnapshot(s)
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	status := plannerCandidateStatus{Total: len(s.Candidates) + len(s.Removed), Removed: append([]removedPlannerCandidate{}, s.Removed...)}
	candidates := []planner.Placement{}
	for _, p := range s.Candidates {
		reasons := []string{}
		if target := m.targetByID(p.ID); target.ID != "" {
			if class := reservationClass(target.Adapter); class != "" {
				if reason := m.reservationBlocker(target, class); reason != "" {
					reasons = append(reasons, reason)
				}
			}
		}
		for _, old := range s.Placements {
			if old.RuntimeClass != "" && !m.plannerPlacementLiveLocked(old) && old.NodeID == p.NodeID && cardsOverlap(old.Cards, p.Cards) && !planner.Same(old, p) {
				reasons = append(reasons, fmt.Sprintf("runtime %s has active or queued demand and live control is unavailable", old.ID))
			}
		}
		if reason := candidateMemoryReason(s, p); reason != "" {
			reasons = append(reasons, reason)
		}
		key := plannerOptionKey(p)
		reason := m.planner.unusable[key+"/"+plannerOptionState(s, p)]
		if reason == "" {
			reason = m.planner.unusable[key+"/"]
		}
		if reason != "" {
			reasons = append(reasons, "option unusable until physical node state changes: "+reason)
		}
		resident := false
		for _, old := range s.Placements {
			resident = resident || planner.Same(old, p)
		}
		if !resident && !m.plannerPlacementLiveLocked(p) {
			reason := "placement is outside live control"
			if p.ControlUnavailable != "" {
				reason += ": " + p.ControlUnavailable
			}
			reasons = append(reasons, reason)
		}
		if len(reasons) > 0 {
			sort.Strings(reasons)
			status.Removed = append(status.Removed, removedPlannerCandidate{ID: p.ID, Model: p.Model, Reason: strings.Join(reasons, "; ")})
			continue
		}
		candidates = append(candidates, p)
	}
	s.Candidates = candidates
	status.Eligible = len(candidates)
	status = plannerSnapshotStatus(s, status)
	m.recordCandidateStatusLocked(status)
	return s
}

// plannerProcessMemory uses the same freshness and reclaim fence as residency
// proof, but counts even a small idle process allocation. It is not proof that
// a complete model is resident.
type plannerProcessMemorySnapshot struct {
	ByTarget map[string]map[string]float64
	Yielding map[string]float64
}

func (m *Manager) plannerProcessMemory() plannerProcessMemorySnapshot {
	out := plannerProcessMemorySnapshot{ByTarget: map[string]map[string]float64{}, Yielding: map[string]float64{}}
	now := time.Now()
	m.progress.runtimeVRAM.Range(func(_, value any) bool {
		snapshot := value.(runtimeVRAMSnapshot)
		freshness := snapshot.cadence + runtimeFailureProbeCadence
		if snapshot.cadence <= 0 {
			freshness = m.leaseTTL
		}
		if now.Sub(snapshot.at) > freshness {
			return true
		}
		seen := map[string]bool{}
		for _, p := range snapshot.processes {
			reclaimed := time.Time{}
			if v, ok := m.progress.runtimeReclaimed.Load(p.TargetID); ok {
				reclaimed = v.(time.Time)
			}
			if p.PID <= 0 || p.VRAMUsedMB < 0 || p.SampledAt.IsZero() || !p.SampledAt.After(reclaimed) || now.Sub(p.SampledAt) > freshness || p.SampledAt.After(snapshot.at) {
				continue
			}
			key := fmt.Sprintf("%s/%d", p.AcceleratorID, p.PID)
			if seen[key] {
				continue
			}
			seen[key] = true
			if p.Yielding {
				out.Yielding[p.AcceleratorID] += float64(p.VRAMUsedMB)
				continue
			}
			if out.ByTarget[p.TargetID] == nil {
				out.ByTarget[p.TargetID] = map[string]float64{}
			}
			out.ByTarget[p.TargetID][p.AcceleratorID] += float64(p.VRAMUsedMB)
		}
		return true
	})
	return out
}

func availableVRAMMiB(total, free, yielding float64) float64 {
	available := free + max(0, yielding)
	if total > 0 {
		available = min(total, available)
	}
	return available
}

// A load may coexist with an idle installed runtime only after checking fresh
// queue facts. Its memory remains reserved by the snapshot/admission fit; no
// stop or reclaim is implied by skipping its advertised resident models.
func (m *Manager) plannerRuntimeIdle(ctx context.Context, t Target) (bool, error) {
	if t.Active > 0 || t.QueueRunning > 0 || t.QueuePending > 0 {
		return false, nil
	}
	rows, err := m.controllerWorkloadSummaries(ctx)
	if err != nil {
		return false, err
	}
	for _, w := range rows {
		if w.CancellationOwner != "" || w.Request.Adapter != t.Adapter {
			continue
		}
		id := w.Decision.TargetID
		if w.Plan != nil && w.Plan.TargetID != "" {
			id = w.Plan.TargetID
		}
		if id == "" {
			id = w.Request.PinnedTargetID
		}
		if id == "" || id == t.ID {
			return false, nil
		}
	}
	return true, nil
}

func (m *Manager) plannerBackgroundLoadReady(ctx context.Context, p planner.Placement) (bool, error) {
	sharing := false
	for _, t := range m.Targets() {
		if runtimeClass(t.Adapter) == "" || t.NodeID != p.NodeID || !cardsOverlap(p.Cards, targetAccelerators(t)) || m.runtimePaused(t.ID) {
			continue
		}
		idle, err := m.plannerRuntimeIdle(ctx, t)
		if err != nil || !idle {
			return false, err
		}
		sharing = true
	}
	if !sharing {
		return true, nil
	}
	needMemory := false
	for _, card := range p.Cards {
		needMemory = needMemory || p.VRAMMiB[card] > 0 || p.Memory[card].Mean > 0
	}
	if !needMemory {
		return true, nil
	}
	nodes := m.nodes
	if nodes == nil {
		nodes, _ = m.store.(store.NodeStore)
	}
	if nodes == nil {
		return false, nil
	}
	inventory, err := nodes.ListNodes(ctx)
	if err != nil {
		return false, err
	}
	available := map[string]float64{}
	yielding := m.plannerProcessMemory().Yielding
	for _, n := range inventory {
		if n.ID != p.NodeID {
			continue
		}
		for _, c := range n.Accelerators {
			available[c.ID] = availableVRAMMiB(float64(c.VRAMTotalMB), float64(c.VRAMFreeMB), yielding[c.ID])
		}
	}
	for _, card := range p.Cards {
		if max(p.VRAMMiB[card], p.Memory[card].Mean) > available[card] {
			return false, nil
		}
	}
	return true, nil
}

// These diagnostics describe the exact admitted snapshot, including shadow passes.
func plannerSnapshotStatus(s planner.Snapshot, status plannerCandidateStatus) plannerCandidateStatus {
	status.Candidates = []plannerEligibleCandidate{}
	for _, p := range s.Candidates {
		status.Candidates = append(status.Candidates, plannerEligibleCandidate{p.ID, p.Model})
	}
	sort.Slice(status.Candidates, func(i, j int) bool {
		a, b := status.Candidates[i], status.Candidates[j]
		if a.Model != b.Model {
			return a.Model < b.Model
		}
		return a.ID < b.ID
	})
	counts := map[string]plannerQueuedModel{}
	for _, j := range s.Jobs {
		v := counts[j.Model]
		v.Model = j.Model
		if j.Running {
			v.Running++
		} else {
			v.Jobs++
		}
		counts[j.Model] = v
	}
	status.QueuedModels = []plannerQueuedModel{}
	for _, v := range counts {
		status.QueuedModels = append(status.QueuedModels, v)
	}
	sort.Slice(status.QueuedModels, func(i, j int) bool { return status.QueuedModels[i].Model < status.QueuedModels[j].Model })
	return status
}
