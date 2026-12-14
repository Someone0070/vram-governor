package workloads

import (
	"context"
	"fmt"
	"sync"
	"time"

	"vram-governor/internal/domain"
)

// The slow-model watchdog catches a loaded model that writes at a small
// fraction of its calibrated speed. On the 6900 XT a model loaded while the
// card's memory was busy silently lands in system RAM (GTT) and decodes at
// about 1 tok/s instead of 25; it never recovers by itself, and its jobs
// would take hours. When every job writing on a route stays under
// slowWatchdogRatio of the route's calibrated speed for slowWatchdogWindow,
// those jobs are cancelled and the model is unloaded, so the next request
// loads it again properly.

var (
	slowWatchdogInterval = 30 * time.Second
	slowWatchdogWindow   = 3 * time.Minute
	slowWatchdogRatio    = 0.12
	slowWatchdogCooldown = 15 * time.Minute
)

type slowSample struct {
	at     time.Time
	tokens int64
}

type slowWatchdog struct {
	mu        sync.Mutex
	first     map[string]slowSample // workload id -> first sample while writing
	lastFired map[string]time.Time  // target id -> last reload
}

func (m *Manager) slowWatchdogLoop(ctx context.Context) {
	ticker := time.NewTicker(slowWatchdogInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.checkSlowTargets(ctx, time.Now())
		}
	}
}

// slowJob is one writing job's measured pace.
type slowJob struct {
	workload *domain.Workload
	rate     float64
	measured time.Duration
}

func (m *Manager) checkSlowTargets(ctx context.Context, now time.Time) {
	ctx = m.withWorkloadSnapshot(ctx)
	rows, err := m.listWorkloads(ctx)
	if err != nil {
		return
	}
	w := &m.slowWatch
	w.mu.Lock()
	if w.first == nil {
		w.first, w.lastFired = make(map[string]slowSample), make(map[string]time.Time)
	}
	byTarget := make(map[string][]slowJob)
	seen := make(map[string]bool)
	for _, row := range rows {
		if row.Status != domain.WorkloadRunning || row.Plan == nil || row.Plan.Model == "" {
			continue
		}
		live, ok := m.LiveProgress(row.Request.ID)
		if !ok || live.Tokens == 0 { // reading the prompt says nothing about decode speed
			continue
		}
		seen[row.Request.ID] = true
		first, known := w.first[row.Request.ID]
		if !known {
			w.first[row.Request.ID] = slowSample{at: now, tokens: live.Tokens}
			continue
		}
		span := now.Sub(first.at)
		if span <= 0 {
			continue
		}
		byTarget[row.Plan.TargetID] = append(byTarget[row.Plan.TargetID], slowJob{workload: row, rate: float64(live.Tokens-first.tokens) / span.Seconds(), measured: span})
	}
	for id := range w.first {
		if !seen[id] {
			delete(w.first, id)
		}
	}
	var fire []string
	for targetID, jobs := range byTarget {
		target := m.targetByID(targetID)
		if now.Sub(w.lastFired[targetID]) < slowWatchdogCooldown || !m.slowTargetAtConcurrency(target, jobs, now) {
			continue
		}
		w.lastFired[targetID] = now
		fire = append(fire, targetID)
	}
	w.mu.Unlock()
	for _, targetID := range fire {
		m.reloadSlowTarget(ctx, m.targetByID(targetID), byTarget[targetID])
	}
}

// slowTargetAtConcurrency compares both each writer and the route aggregate
// with calibration for this number of writers. The throughput governor stores
// aggregate tok/s by concurrency; model-pool DecodeTPS is the single-stream
// fallback when no curve point is available.
func (m *Manager) slowTargetAtConcurrency(target Target, jobs []slowJob, now time.Time) bool {
	if target.ID == "" || len(jobs) == 0 {
		return false
	}
	if jobs[0].workload == nil || jobs[0].workload.Plan == nil {
		return false
	}
	model := jobs[0].workload.Plan.Model
	pool, ok := target.ModelPools[model]
	if !ok || pool.DecodeTPS <= 0 {
		return false
	}
	var aggregate float64
	for _, job := range jobs {
		if job.workload == nil || job.workload.Plan == nil || job.workload.Plan.Model != model || job.measured < slowWatchdogWindow {
			return false
		}
		aggregate += job.rate
	}
	concurrency := len(jobs)
	calibratedAggregate := 0.0
	m.parkWatch.mu.Lock()
	curve := m.parkWatch.curves[target.ID][concurrency]
	if curve != nil && curve.model == model && curve.count > 0 && now.Sub(curve.last) < curveStale {
		calibratedAggregate = curve.mean
	}
	m.parkWatch.mu.Unlock()
	if calibratedAggregate <= 0 {
		capacity := pool.Slots
		if capacity <= 0 && target.Slots > 0 {
			capacity = target.Slots
		}
		if capacity <= 0 || capacity > concurrency {
			capacity = concurrency
		}
		calibratedAggregate = pool.DecodeTPS * float64(capacity)
	}
	if aggregate >= calibratedAggregate*slowWatchdogRatio {
		return false
	}
	perJobThreshold := calibratedAggregate / float64(concurrency) * slowWatchdogRatio
	for _, job := range jobs {
		if job.rate >= perJobThreshold {
			return false
		}
	}
	return true
}

// slowTarget reports whether every writing job on target has been measured
// long enough and runs far below the route's calibrated decode speed.
func slowTarget(target Target, jobs []slowJob) bool {
	if target.ID == "" || len(jobs) == 0 {
		return false
	}
	for _, job := range jobs {
		pool, ok := target.ModelPools[job.workload.Plan.Model]
		if !ok || pool.DecodeTPS <= 0 || job.measured < slowWatchdogWindow || job.rate >= pool.DecodeTPS*slowWatchdogRatio {
			return false
		}
	}
	return true
}

func (m *Manager) reloadSlowTarget(ctx context.Context, target Target, jobs []slowJob) {
	model := jobs[0].workload.Plan.Model
	pool := target.ModelPools[model]
	m.log.Warn("model writes far below its calibrated speed (probably spilled out of VRAM); cancelling its jobs and reloading it",
		"target_id", target.ID, "model", model, "tok_per_s", jobs[0].rate, "calibrated_tok_per_s", pool.DecodeTPS, "jobs", len(jobs))
	for _, job := range jobs {
		m.audit(ctx, job.workload.Request.OwnerID, job.workload.Request.ID, "workload.slow_model_reload", "warning",
			map[string]any{"target_id": target.ID, "model": model, "tok_per_s": job.rate, "calibrated_tok_per_s": pool.DecodeTPS})
		if err := m.CancelWithReason(ctx, job.workload.Request.ID, job.workload.Request.OwnerID, false, "controller slow-model watchdog: decode speed below calibrated threshold; reloading "+model); err != nil {
			m.log.Error("slow-model watchdog could not cancel a job", "workload_id", job.workload.Request.ID, "error", err)
		}
	}
	key := fmt.Sprintf("slow-model-reload:%s:%s:%d", target.ID, model, time.Now().Unix())
	if _, _, err := m.ConfigureResidency(ctx, target.ID, model, domain.ResidencyColdDisk, domain.ResidencyAuto, "slow-model-watchdog", key); err != nil {
		m.log.Error("slow-model watchdog could not unload the model", "target_id", target.ID, "model", model, "error", err)
	}
}
