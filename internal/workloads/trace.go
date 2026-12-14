package workloads

import (
	"context"
	"sync"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// Record scheduling facts before dispatch, while the admitted row is durable.
// Reporting failures must not turn an admitted inference into a backend retry.
func (m *Manager) recordTraceAdmission(ctx context.Context, w *domain.Workload, target Target) {
	backing, ok := m.store.(store.TraceStore)
	if !ok || w.StartedAt == nil {
		return
	}
	cards := targetAccelerators(target)
	m.mu.RLock()
	targets := make(map[string]Target, len(m.targets))
	for id, t := range m.targets {
		targets[id] = t
	}
	m.mu.RUnlock()
	m.placementMu.Lock()
	concurrency := 0
	peers := []string{}
	for _, p := range m.activePlacements {
		if targetsShareAccelerator(target, targets[p.targetID]) {
			concurrency++
			if p.workloadID != w.Request.ID {
				peers = append(peers, p.workloadID)
			}
		}
	}
	m.placementMu.Unlock()
	fact := store.TraceReservation{AdmittedAt: *w.StartedAt, Model: w.Plan.Model, TargetID: target.ID, AcceleratorIDs: cards, Concurrency: max(1, concurrency), SharedObserved: concurrency > 1}
	id := w.Request.ID
	m.traceWrite(func(recordCtx context.Context) {
		if err := backing.RecordTraceAdmission(recordCtx, id, fact); err != nil {
			m.log.Warn("trace admission facts unavailable", "workload_id", id, "error", err)
		}
		for _, peer := range peers {
			if err := backing.RecordTraceShared(recordCtx, peer); err != nil {
				m.log.Warn("trace sharing facts unavailable", "workload_id", peer, "error", err)
			}
		}
	})
}
func (m *Manager) recordTraceRelease(ctx context.Context, id string) {
	if backing, ok := m.store.(store.TraceStore); ok {
		at := time.Now().UTC()
		m.traceWrite(func(recordCtx context.Context) {
			if err := backing.RecordTraceRelease(recordCtx, id, at); err != nil {
				m.log.Warn("trace release facts unavailable", "workload_id", id, "error", err)
			}
		})
	}
}

// Trace facts are written in order off the admission and release paths: a
// slow database must not delay scheduling.
type traceWriter struct {
	mu      sync.Mutex
	queue   []func(context.Context)
	running bool
}

const traceQueueLimit = 10000

func (m *Manager) traceWrite(write func(context.Context)) {
	w := &m.traceLog
	w.mu.Lock()
	if len(w.queue) >= traceQueueLimit {
		w.queue = w.queue[1:]
	}
	w.queue = append(w.queue, write)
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
			next := w.queue[0]
			w.queue = w.queue[1:]
			w.mu.Unlock()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			next(ctx)
			cancel()
		}
	}()
}

// waitTraceWrites is for tests and shutdown paths that read facts back.
func (m *Manager) waitTraceWrites() {
	for {
		m.traceLog.mu.Lock()
		idle := !m.traceLog.running && len(m.traceLog.queue) == 0
		m.traceLog.mu.Unlock()
		if idle {
			return
		}
		time.Sleep(time.Millisecond)
	}
}
