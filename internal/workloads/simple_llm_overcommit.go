package workloads

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"vram-governor/internal/domain"
)

const simpleLLMParkOnFullPool = false

func (m *Manager) simpleLLMPlannedUse(req Requirements) int {
	need := max(0, req.ContextTokens-req.OutputTokens)
	m.mu.RLock()
	targets := make([]Target, 0, len(m.targets))
	for _, target := range m.targets {
		if containsString(target.Models, req.Model) {
			targets = append(targets, target)
		}
	}
	m.mu.RUnlock()
	growth := 0
	for _, target := range targets {
		if pool, ok := modelPool(target, req.Model); ok {
			growth = max(growth, m.simpleLLMGrowth(target.ID, pool, 1))
		}
	}
	return need + growth
}

func simpleLLMSnapshotName(routeID string, slot int) string {
	sum := sha256.Sum256([]byte(routeID))
	return fmt.Sprintf("simple-%s-slot-%d.kv", hex.EncodeToString(sum[:6]), slot)
}

func restoreSimpleLLMKV(ctx context.Context, adapter *HTTPAdapter, target Target, model string, slot int, filename string) bool {
	return filename != "" && slot >= 0 && adapter != nil && adapter.simpleLLMSlotAction(ctx, target, model, slot, "restore", filename) == nil
}

func simpleLLMLeastInvested(jobs []simpleLLMAssignment, safe func(simpleLLMAssignment) bool) (simpleLLMAssignment, bool) {
	var chosen simpleLLMAssignment
	found := false
	for _, job := range jobs {
		if safe != nil && !safe(job) {
			continue
		}
		if !found || job.outputTokens < chosen.outputTokens {
			chosen, found = job, true
		}
	}
	return chosen, found
}

func (a *HTTPAdapter) simpleLLMSlotAction(ctx context.Context, target Target, model string, slot int, action, filename string) error {
	endpoint := strings.TrimRight(target.Endpoint, "/") + fmt.Sprintf("/slots/%d?action=%s", slot, url.QueryEscape(action))
	u, err := url.Parse(endpoint)
	if err != nil {
		return err
	}
	if model != "" {
		q := u.Query()
		q.Set("model", model)
		u.RawQuery = q.Encode()
	}
	body, err := json.Marshal(map[string]string{"filename": filename})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	client := a.client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("llama.cpp slot %s returned %s", action, resp.Status)
	}
	return nil
}

// simpleLLMGrowth returns the measured route writing rate multiplied by the
// measured pause latency and watchdog cadence. Before observations exist it
// uses the pool's calibrated decode rate, as the legacy watchdog does.
func (m *Manager) simpleLLMGrowth(routeID string, pool ModelPool, jobs int) int {
	if jobs < 1 {
		jobs = 1
	}
	w := &m.parkWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	w.initLocked()
	rate := w.rateLocked(routeID, pool, jobs)
	return int(rate * w.reactionLocked(routeID).Seconds())
}

func (m *Manager) simpleLLMSetHandle(id string, adapter *HTTPAdapter, target Target, handle *domain.ExecutionHandle) {
	if handle == nil {
		return
	}
	m.simpleLLM.mu.Lock()
	if assignment, ok := m.simpleLLM.running[id]; ok {
		assignment.adapter, assignment.target, assignment.handle = adapter, target, handle
		m.simpleLLM.running[id] = assignment
	}
	m.simpleLLM.mu.Unlock()
}

func (m *Manager) simpleLLMUpdateUsage(id string, adapter *HTTPAdapter, handle *domain.ExecutionHandle) {
	if adapter == nil || handle == nil {
		return
	}
	progress, ok := adapter.RunProgress(handle.ExternalID)
	if !ok {
		return
	}
	m.simpleLLM.mu.Lock()
	if assignment, exists := m.simpleLLM.running[id]; exists {
		used := assignment.promptTokens + int(assignment.outputBase+max(int64(0), progress.Tokens))
		if progress.PromptTotal > 0 {
			used = int(progress.PromptTotal) + int(max(int64(0), progress.Tokens-progress.PrefilledTokens))
			assignment.actualPrompt = int(progress.PromptTotal)
		}
		state := m.simpleLLM.routes[assignment.routeID]
		if state != nil {
			state.contextTokens = max(0, state.contextTokens-assignment.usedTokens+used)
		}
		assignment.usedTokens = used
		assignment.outputTokens = assignment.outputBase + progress.Tokens
		m.simpleLLM.running[id] = assignment
	}
	m.simpleLLM.mu.Unlock()
}

// checkSimpleLLMOvercommittedPools samples the simple scheduler's own live
// execution progress and parks the least-invested safe stream when the
// measured pause reaction margin no longer fits.
func (m *Manager) checkSimpleLLMOvercommittedPools(_ context.Context, now time.Time) {
	type route struct {
		target  Target
		pool    ModelPool
		jobs    []simpleLLMAssignment
		used    int
		written int64
	}
	m.simpleLLM.mu.Lock()
	routes := make(map[string]*route)
	for id, assignment := range m.simpleLLM.running {
		if assignment.target.Cloud || assignment.model == "" || assignment.handle == nil || assignment.adapter == nil || assignment.paused {
			continue
		}
		pool, ok := modelPool(assignment.target, assignment.model)
		if !ok || pool.PoolTokens <= 0 {
			continue
		}
		progress, alive := assignment.adapter.RunProgress(assignment.handle.ExternalID)
		if !alive {
			continue
		}
		used := assignment.promptTokens + int(assignment.outputBase+progress.Tokens)
		if progress.PromptTotal > 0 {
			used = int(progress.PromptTotal) + int(max(int64(0), progress.Tokens-progress.PrefilledTokens))
			assignment.actualPrompt = int(progress.PromptTotal)
		}
		state := m.simpleLLM.routes[assignment.routeID]
		if state != nil {
			state.contextTokens = max(0, state.contextTokens-assignment.usedTokens+used)
		}
		assignment.usedTokens, assignment.outputTokens = used, assignment.outputBase+progress.Tokens
		m.simpleLLM.running[id] = assignment
		key := assignment.routeID
		r := routes[key]
		if r == nil {
			r = &route{target: assignment.target, pool: pool}
			routes[key] = r
		}
		r.jobs = append(r.jobs, assignment)
		r.used += used
		r.written += progress.Tokens
	}
	m.simpleLLM.mu.Unlock()

	w := &m.parkWatch
	w.mu.Lock()
	w.initLocked()
	type victim struct {
		id         string
		assignment simpleLLMAssignment
		used       int
		reason     string
	}
	var victims []victim
	for routeID, r := range routes {
		last, sampled := w.at[routeID]
		if sampled && now.After(last) {
			delta := r.written - w.total[routeID]
			if delta >= 0 {
				w.rate[routeID] = .7*w.rate[routeID] + .3*float64(delta)/now.Sub(last).Seconds()
			}
		} else {
			w.rate[routeID] = r.pool.DecodeTPS * float64(len(r.jobs))
		}
		w.total[routeID], w.at[routeID] = r.written, now
		// Parking is off (owner, 2026-11-22: jobs finish quickly, over-admission
		// is not worth its complexity). A parked job kept its route busy while
		// the card sat idle. This loop now only samples live token use, which
		// admission reads; an overflow is retried by the fallback path.
		if !simpleLLMParkOnFullPool || len(r.jobs) < 2 {
			continue
		}
		free := r.pool.PoolTokens - r.used
		if free > int(w.rateLocked(routeID, r.pool, len(r.jobs))*w.reactionLocked(routeID).Seconds()) {
			continue
		}
		assignment, found := simpleLLMLeastInvested(r.jobs, func(assignment simpleLLMAssignment) bool {
			id := ""
			if assignment.workload != nil {
				id = assignment.workload.Request.ID
			}
			if id == "" {
				return false
			}
			m.mu.RLock()
			session := m.streamSessions[id]
			m.mu.RUnlock()
			if session == nil {
				return true // non-streaming work has exposed no partial output; replay is safe
			}
			session.mu.Lock()
			defer session.mu.Unlock()
			canPause, _ := session.pauseStateLocked()
			return canPause
		})
		if found {
			victims = append(victims, victim{id: assignment.workload.Request.ID, assignment: assignment, used: free, reason: "context pool nearly full"})
		}
	}
	w.mu.Unlock()
	for _, victim := range victims {
		m.simpleLLM.mu.Lock()
		current, ok := m.simpleLLM.running[victim.id]
		if !ok || current.paused || current.handle != victim.assignment.handle {
			m.simpleLLM.mu.Unlock()
			continue
		}
		current.paused = true
		m.simpleLLM.running[victim.id] = current
		if state := m.simpleLLM.routes[current.routeID]; state != nil {
			state.parkedVictim = victim.id
			state.parkedVictimGone = false
		}
		m.simpleLLM.mu.Unlock()
		m.mu.RLock()
		session := m.streamSessions[victim.id]
		m.mu.RUnlock()
		if current.slotID < 0 {
			continue
		}
		if current.snapshot == "" && session != nil {
			filename := simpleLLMSnapshotName(current.routeID, current.slotID)
			saveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := current.adapter.simpleLLMSlotAction(saveCtx, current.target, current.model, current.slotID, "save", filename); err == nil {
				current.snapshot = filename
			}
			cancel()
		}
		m.simpleLLM.mu.Lock()
		if assignment, exists := m.simpleLLM.running[victim.id]; exists && assignment.handle == current.handle {
			assignment.snapshot = current.snapshot
			m.simpleLLM.running[victim.id] = assignment
			m.simpleLLM.parked[victim.id] = assignment
		}
		m.simpleLLM.mu.Unlock()
		ref := asyncRunRef{adapter: current.adapter, runID: current.handle.ExternalID, session: session}
		if !ref.park(current.adapter, current.target, current.model) {
			m.simpleLLM.mu.Lock()
			current.paused = false
			m.simpleLLM.running[victim.id] = current
			if state := m.simpleLLM.routes[current.routeID]; state != nil && state.parkedVictim == victim.id {
				state.parkedVictim = ""
				state.parkedVictimGone = false
			}
			delete(m.simpleLLM.parked, victim.id)
			m.simpleLLM.mu.Unlock()
			continue
		}
		m.log.Info("parking simple llama.cpp job", "target_id", current.target.ID, "workload_id", victim.id, "free_tokens", victim.used, "reason", victim.reason)
	}
}
