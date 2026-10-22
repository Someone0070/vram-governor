package workloads

import (
	"context"
	"fmt"
	"sync"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

// Capability rows are written off the scheduling path: a slow database must
// never hold the park-watch lock or delay a finished job.
type capabilityWriter struct {
	mu        sync.Mutex
	queue     []capability.Record
	running   bool
	lastCurve map[string]time.Time
}

const capabilityQueueLimit = 1000

func (m *Manager) appendCapabilitySpeed(id string, at time.Time, speed capability.SpeedObservation) {
	backing, ok := m.store.(store.CapabilityStore)
	if !ok {
		return
	}
	w := &m.capabilityLog
	w.mu.Lock()
	if len(w.queue) >= capabilityQueueLimit {
		w.queue = w.queue[1:]
	}
	w.queue = append(w.queue, capability.Record{ID: id, At: at, Kind: "speed", Speed: &speed})
	if w.running || !m.trackAsync() {
		w.mu.Unlock()
		return
	}
	w.running = true
	w.mu.Unlock()
	go func() {
		defer m.untrackAsync()
		for {
			w.mu.Lock()
			if len(w.queue) == 0 {
				w.running = false
				w.mu.Unlock()
				return
			}
			record := w.queue[0]
			w.queue = w.queue[1:]
			w.mu.Unlock()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if err := backing.AppendCapability(ctx, record); err != nil {
				m.log.Warn("capability speed persistence failed", "error", err)
			}
			cancel()
		}
	}()
}

// curveDue keeps one persisted curve sample per target and job count per
// minute; the in-memory curve still takes every tick.
func (m *Manager) curveDue(target string, n int, at time.Time) bool {
	w := &m.capabilityLog
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.lastCurve == nil {
		w.lastCurve = map[string]time.Time{}
	}
	key := fmt.Sprintf("%s|%d", target, n)
	if last, ok := w.lastCurve[key]; ok && at.Sub(last) < time.Minute {
		return false
	}
	w.lastCurve[key] = at
	return true
}
func (m *Manager) persistCapabilitySpeed(w *domain.Workload, t Target) {
	p := w.Execution.Performance
	normalizeWallClockPerformance(p)
	if p.DecodeTPS <= 0 || p.PromptTPS <= 0 {
		return
	}
	m.parkWatch.mu.Lock()
	n := m.parkWatch.peakConcurrency[w.Request.ID]
	delete(m.parkWatch.peakConcurrency, w.Request.ID)
	_, shared := m.parkWatch.shared[w.Request.ID]
	m.parkWatch.mu.Unlock()
	if n < 1 {
		n = 1
	}
	learned := n == 1 && !shared && p.CompletionTokens >= 16
	speed := capability.SpeedObservation{Model: w.Plan.Model, TargetID: t.ID, Concurrency: n, PromptTPS: p.PromptTPS, DecodeTPS: p.DecodeTPS, Learned: learned, ActualSeconds: p.DurationMS / 1000}
	m.planner.mu.Lock()
	for _, placement := range m.planner.snapshotCache.Placements {
		if placement.ID == t.ID && placement.Model == w.Plan.Model {
			if seconds, known := planner.JobDuration(placement, float64(p.PromptTokens), float64(p.CompletionTokens), n); known {
				speed.PredictedSeconds = seconds
			}
			break
		}
	}
	m.planner.mu.Unlock()
	m.appendCapabilitySpeed("speed:"+w.Request.ID, time.Now().UTC(), speed)
}
func (m *Manager) loadCapabilitySpeeds() {
	backing, ok := m.store.(store.CapabilityStore)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := store.WalkCapability(ctx, backing, store.CapabilityQuery{Kind: "speed"}, func(r capability.Record) {
		s := r.Speed
		if s == nil {
			return
		}
		if s.Learned {
			if m.speeds.byKey == nil {
				m.speeds.byKey = map[string]*learnedSpeed{}
			}
			key := learnedSpeedKey(s.TargetID, s.Model)
			e := m.speeds.byKey[key]
			if e == nil {
				e = &learnedSpeed{decode: s.DecodeTPS, prompt: s.PromptTPS}
				m.speeds.byKey[key] = e
			} else {
				e.decode += learnedSpeedWeight * (s.DecodeTPS - e.decode)
				e.prompt += learnedSpeedWeight * (s.PromptTPS - e.prompt)
			}
			e.samples++
		}
		if s.Curve {
			w := &m.parkWatch
			if w.curves == nil {
				w.curves = map[string]map[int]*tpsStat{}
				w.prevTokens = map[string]int64{}
				w.prevSet = map[string]string{}
				w.prevAt = map[string]time.Time{}
			}
			if w.curves[s.TargetID] == nil {
				w.curves[s.TargetID] = map[int]*tpsStat{}
			}
			if w.curves[s.TargetID][s.Concurrency] == nil || w.curves[s.TargetID][s.Concurrency].model != s.Model {
				w.curves[s.TargetID][s.Concurrency] = &tpsStat{model: s.Model}
			}
			w.curves[s.TargetID][s.Concurrency].add(s.DecodeTPS, r.At)
		}
	})
	if err != nil {
		m.log.Warn("capability speeds reload failed", "error", err)
	}
	m.parkWatch.persistCurve = func(target, model string, n int, sample float64, at time.Time) {
		if !m.curveDue(target, n, at) {
			return
		}
		m.appendCapabilitySpeed(fmt.Sprintf("curve:%s:%d", target, at.UnixNano()), at, capability.SpeedObservation{TargetID: target, Model: model, Concurrency: n, DecodeTPS: sample, Curve: true})
	}
}

func (m *Manager) noteCapabilityConcurrencyLocked(target string) {
	var ids []string
	for id, p := range m.activePlacements {
		if p.targetID == target {
			ids = append(ids, id)
		}
	}
	m.parkWatch.mu.Lock()
	defer m.parkWatch.mu.Unlock()
	if m.parkWatch.peakConcurrency == nil {
		m.parkWatch.peakConcurrency = map[string]int{}
	}
	if m.parkWatch.shared == nil {
		m.parkWatch.shared = map[string]time.Time{}
	}
	for _, id := range ids {
		if len(ids) > 1 {
			m.parkWatch.shared[id] = time.Now()
		}
		if len(ids) > m.parkWatch.peakConcurrency[id] {
			m.parkWatch.peakConcurrency[id] = len(ids)
		}
	}
}
