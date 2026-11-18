package workloads

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
	"vram-governor/internal/trace"
	"vram-governor/internal/wsproto"
)

const ramHistoryWindow = 24 * time.Hour

// RAMHints reads terminal history through the indexed finished_at/id range,
// plus the separate active inventory. No ListWorkloads/full-history scan.
func (m *Manager) RAMHints(ctx context.Context, now time.Time, sizes map[string]map[string]int64) (map[string]wsproto.WarmHintPayload, error) {
	// Hints go out every 3 s; building a full snapshot for each was 17% of all
	// controller allocation (2026-11-18). The planner pass's own is fresh enough.
	snapshot, ok := m.recentPlannerSnapshot(10 * time.Second)
	if !ok {
		var err error
		if snapshot, err = m.PlannerSnapshot(context.WithValue(ctx, plannerCachedHistoryKey{}, true)); err != nil {
			return nil, err
		}
	}
	backing, ok := m.store.(store.TraceStore)
	if !ok {
		return nil, errors.New("RAM history unavailable")
	}
	targets := m.Targets()
	targetNodes := map[string]string{}
	for _, t := range targets {
		targetNodes[t.ID] = t.NodeID
		if !t.Enabled || t.Cloud || t.Quarantined || t.NodeID == "" {
			continue
		}
		// Even a route without measured speeds is eligible for RAM retention.
		models := append([]string{}, t.Models...)
		for model := range t.ModelPools {
			models = appendUnique(models, model)
		}
		for _, model := range models {
			if model == "" || model == "*" {
				continue
			}
			found := false
			for _, p := range snapshot.Candidates {
				if p.ID == t.ID && p.Model == model {
					found = true
					break
				}
			}
			if !found {
				snapshot.Candidates = append(snapshot.Candidates, planner.Placement{ID: t.ID, NodeID: t.NodeID, Model: model, Cards: targetAccelerators(t)})
			}
		}
	}
	// Include cold local copies so the measured demand horizon covers files
	// that currently have neither queued work nor an advertised route.
	for _, inv := range snapshot.Disks {
		for _, f := range inv.Files {
			snapshot.Candidates = append(snapshot.Candidates, planner.Placement{ID: "disk:" + f.Path, NodeID: inv.NodeID, Model: f.Model})
		}
	}
	m.planner.mu.Lock()
	records := append([]capability.Record(nil), m.planner.capRecords...)
	plan := m.planner.ramPlan
	planAt := m.planner.ramPlanAt
	m.planner.mu.Unlock()
	// Shift a cached prediction to this tick, dropping completed holds/jobs.
	elapsed := now.Sub(planAt).Seconds()
	holds := []planner.Hold{}
	assignments := []planner.Assignment{}
	if !planAt.IsZero() {
		for _, h := range plan.Holds {
			if h.Finish > elapsed {
				h.Start = math.Max(0, h.Start-elapsed)
				h.Finish -= elapsed
				holds = append(holds, h)
			}
		}
		for _, a := range plan.Assignments {
			if a.Finish > elapsed {
				a.Start = math.Max(0, a.Start-elapsed)
				a.Finish -= elapsed
				assignments = append(assignments, a)
			}
		}
	}
	plan.Holds, plan.Assignments = holds, assignments
	views := planner.Views(records)
	// The history is kept between ticks and only rows finished since the last
	// walk are read: re-reading 24 h of workload bodies every 3 s took 77% of
	// the controller's CPU and ~8 GB of allocation per 30 s in production.
	m.ramHistory.mu.Lock()
	defer m.ramHistory.mu.Unlock()
	if m.ramHistory.seen == nil {
		m.ramHistory.seen = map[string]bool{}
	}
	seen := m.ramHistory.seen
	fresh := []planner.RAMUse{}
	add := func(row store.TraceRow) error {
		if row.Workload.CancellationOwner != "" {
			return nil
		}
		r := trace.FromRow(row)
		if n := len(row.Reservations); n > 0 {
			r.TargetID = row.Reservations[n-1].TargetID
		}
		if seen[r.ID] {
			return nil
		}
		seen[r.ID] = true
		u := planner.RAMUse{Model: r.Model, NodeID: targetNodes[r.TargetID], Arrival: r.Arrival, Work: float64(r.PromptTokens + r.CompletionTokens)}
		if r.StartedAt != nil {
			u.UsedAt = *r.StartedAt
		}
		if u.Work <= 0 {
			u.Work = float64(max(1, r.ContextTokens, r.MaxOutput))
		}
		fresh = append(fresh, u)
		return nil
	}
	since := now.Add(-ramHistoryWindow)
	walkFrom := since
	if !m.ramHistory.walked.IsZero() && m.ramHistory.walked.After(since) {
		walkFrom = m.ramHistory.walked
	}
	if walkFrom.Before(now) {
		if err := trace.Walk(ctx, backing, walkFrom, now, add); err != nil {
			return nil, err
		}
		m.ramHistory.walked = now
	}
	kept := m.ramHistory.uses[:0]
	for _, u := range m.ramHistory.uses {
		if !u.Arrival.Before(since) {
			kept = append(kept, u)
		}
	}
	m.ramHistory.uses = append(kept, fresh...)
	history := append([]planner.RAMUse(nil), m.ramHistory.uses...)
	if len(seen) > 4*len(m.ramHistory.uses)+1024 {
		// Forget ids that aged out with their uses.
		m.ramHistory.seen = map[string]bool{}
	}
	active, err := backing.ListFleetActive(ctx)
	if err != nil {
		return nil, err
	}
	for _, row := range active {
		_ = add(row)
	}
	ranked := planner.RankRAM(now, since, snapshot, plan, views, history, sizes)
	parked, unknown := m.parkedRAM(active, records, targetNodes)
	out := map[string]wsproto.WarmHintPayload{}
	for node, pins := range ranked {
		hint := wsproto.WarmHintPayload{At: now, Ranked: pins, ParkedKVBytes: parked[node], ParkedKVUnknown: unknown[node]}
		for _, p := range pins {
			hint.Models = append(hint.Models, p.Model)
		}
		out[node] = hint
	}
	for _, t := range targets {
		if t.NodeID != "" {
			if _, ok := out[t.NodeID]; !ok {
				out[t.NodeID] = wsproto.WarmHintPayload{At: now, Ranked: []planner.RAMPin{}, ParkedKVBytes: parked[t.NodeID], ParkedKVUnknown: unknown[t.NodeID]}
			}
		}
	}
	return out, nil
}

// Parked RAM is derived from the controller's paused streams and measured KV
// bytes/token on the exact target. Unknown accounting is explicit and causes
// the keeper to stop speculative pinning, rather than assuming zero.
func (m *Manager) parkedRAM(rows []store.TraceRow, records []capability.Record, nodes map[string]string) (map[string]int64, map[string]bool) {
	bytes := map[string]int64{}
	unknown := map[string]bool{}
	for _, row := range rows {
		w := row.Workload
		if w.CancellationOwner != "" {
			continue
		}
		m.mu.RLock()
		session := m.streamSessions[w.Request.ID]
		m.mu.RUnlock()
		if session == nil {
			if w.ResumeDelivered != nil && len(w.ResumeDelivered.Events) > 0 && (w.Status == domain.WorkloadQueued || w.Status == domain.WorkloadWaiting) {
				if n := len(row.Reservations); n > 0 {
					if node := nodes[row.Reservations[n-1].TargetID]; node != "" {
						unknown[node] = true
					}
				}
			}
			continue
		}
		session.mu.Lock()
		paused := session.poolPaused
		tokens := session.forwardedTokens
		session.mu.Unlock()
		if !paused {
			continue
		}
		r := trace.FromRow(row)
		if n := len(row.Reservations); n > 0 {
			r.TargetID = row.Reservations[n-1].TargetID
		}
		node := nodes[r.TargetID]
		if node == "" {
			continue
		}
		perToken := 0.0
		// Use the latest successful observation for this runtime's target/model.
		for _, record := range records {
			o := record.Load
			if o == nil || o.TargetID != r.TargetID || o.Model != r.Model || o.Outcome != "loaded" || o.Config.Context <= 0 {
				continue
			}
			kv := 0.0
			for _, b := range o.Buffers {
				kv += b.KV + b.SWAKV
			}
			if kv > 0 {
				perToken = kv * float64(1<<20) / float64(o.Config.Context)
			}
		}
		prompt := r.PromptTokens
		if prompt <= 0 {
			prompt = int64(max(0, r.ContextTokens-r.MaxOutput))
		}
		if prompt <= 0 {
			prompt = int64(math.Ceil(float64(r.Shape.PromptBytes) / 4))
		}
		if perToken <= 0 {
			unknown[node] = true
			continue
		}
		bytes[node] += int64(math.Ceil(float64(max(int64(1), prompt+tokens)) * perToken))
	}
	return bytes, unknown
}

// ramHistoryCache holds the decayed-demand history between RAM hint ticks.
type ramHistoryCache struct {
	mu     sync.Mutex
	uses   []planner.RAMUse
	seen   map[string]bool
	walked time.Time
}
