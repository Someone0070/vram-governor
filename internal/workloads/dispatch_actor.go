package workloads

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"
)

func dispatchFailureBackoff(route, model string, count int) time.Duration {
	if count < 1 {
		count = 1
	}
	base := 30 * time.Second
	for i := 1; i < count && base < 15*time.Minute; i++ {
		base *= 2
	}
	if base > 15*time.Minute {
		base = 15 * time.Minute
	}
	h := sha256.Sum256([]byte(route + "\x00" + model + "\x00" + fmt.Sprint(count)))
	// Stable ±10% jitter keeps tests deterministic and avoids synchronized retries.
	n := int64(binary.BigEndian.Uint16(h[:2]))
	offset := (n*2000/65535 - 1000) // -1000..1000 per 10000
	result := time.Duration(int64(base) * (10000 + offset) / 10000)
	if result > 15*time.Minute {
		return 15 * time.Minute
	}
	return result
}

// DispatchActorConfig opts selected routes into resident-model fast admission.
type DispatchActorConfig struct {
	Enabled           bool
	Routes            []string
	EngineQueueFactor float64
	MetricsStaleAfter time.Duration
	MaxWaitSeconds    int
	SwitchCostSeconds float64
}

func (c DispatchActorConfig) normalized() DispatchActorConfig {
	if c.EngineQueueFactor < 0 {
		c.EngineQueueFactor = 1
	}
	if c.EngineQueueFactor == 0 {
		c.EngineQueueFactor = 1
	}
	if c.MetricsStaleAfter <= 0 {
		c.MetricsStaleAfter = 1500 * time.Millisecond
	}
	if c.MaxWaitSeconds <= 0 {
		c.MaxWaitSeconds = 120
	}
	if c.SwitchCostSeconds <= 0 {
		c.SwitchCostSeconds = 30
	}
	return c
}

type DispatchEvent interface{ dispatchEvent() }

type JobArrived struct {
	ID, Model        string
	EnqueuedAt       time.Time
	EstimatedSeconds float64
}

func (JobArrived) dispatchEvent() {}

type JobCancelled struct{ ID string }

func (JobCancelled) dispatchEvent() {}

type JobAdmissionRejected struct{ ID string }

func (JobAdmissionRejected) dispatchEvent() {}

type DispatchRebuild struct {
	Resident        string
	Waiting         []JobArrived
	InFlight        []JobArrived
	CalibratedSlots map[string]int
	LoadCosts       map[string]float64
	FailedUntil     map[string]time.Time
	FailedReason    map[string]string
	FailureCount    map[string]int
}

func (DispatchRebuild) dispatchEvent() {}

// JobLeaseGranted means the existing admission path has acquired its fenced lease.
type JobLeaseGranted struct{ ID string }

func (JobLeaseGranted) dispatchEvent() {}

type JobStarted struct{ ID string }

func (JobStarted) dispatchEvent() {}

type JobCompleted struct{ ID string }

func (JobCompleted) dispatchEvent() {}

type JobFailed struct{ ID string }

func (JobFailed) dispatchEvent() {}

type MetricsSample struct {
	At          time.Time // receive time, assigned by the poller
	Model       string
	Generation  uint64
	Slots, Busy int
}

func (MetricsSample) dispatchEvent() {}

type DispatchTimer struct{ At time.Time }

func (DispatchTimer) dispatchEvent() {}

type DispatchSwitchDone struct {
	Model      string
	OK         bool
	LoadFailed bool
	Generation uint64
	Err        string
}

func (DispatchSwitchDone) dispatchEvent() {}

type DispatchTransitionStarted struct{ Model string }

func (DispatchTransitionStarted) dispatchEvent() {}

type DispatchResidencySettled struct {
	Model string
	Tier  string
	OK    bool
	Err   string
}

func (DispatchResidencySettled) dispatchEvent() {}

type DispatchRouteQuarantined struct{ Quarantined bool }

func (DispatchRouteQuarantined) dispatchEvent() {}

type dispatchBarrier struct{ done chan struct{} }

func (dispatchBarrier) dispatchEvent() {}

type dispatchJob struct {
	model            string
	enqueued         time.Time
	estimatedSeconds float64
}

type dispatchActorState struct {
	jobs             map[string]dispatchJob
	queues           map[string][]string
	inflight         map[string]bool
	offered          map[string]bool
	resident         string
	slots, busy      int
	calibratedSlots  map[string]int
	metricsAt        time.Time
	startedAt        map[string]time.Time
	meanSeconds      map[string]float64
	switching        string
	switchSince      time.Time
	switchIssued     bool
	switchCost       map[string]float64
	modelLoadCost    map[string]float64
	failedUntil      map[string]time.Time
	failedReason     map[string]string
	failureCount     map[string]int
	switchGeneration uint64
	quarantined      bool
}

type acceleratorDispatcher struct {
	lastDecision    string // only touched by the actor goroutine
	target          string
	config          DispatchActorConfig
	log             *slog.Logger
	events          chan DispatchEvent
	done            chan struct{}
	onAdmit         func([]string)
	onSwitch        func(string, string, uint64)
	onSwitchFailure func(string, time.Time, string)
	onSwitchSuccess func(string)
	onSwitchSettled func(uint64)
	now             func() time.Time
	mu              sync.Mutex
	closed          bool
}

func newAcceleratorDispatcher(target string, cfg DispatchActorConfig, log *slog.Logger, now func() time.Time, admit func([]string)) *acceleratorDispatcher {
	if log == nil {
		log = slog.Default()
	}
	if now == nil {
		now = time.Now
	}
	a := &acceleratorDispatcher{target: target, config: cfg.normalized(), log: log, events: make(chan DispatchEvent, 256), done: make(chan struct{}), onAdmit: admit, now: now}
	go a.run()
	return a
}

func (a *acceleratorDispatcher) send(e DispatchEvent) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return false
	}
	select {
	case a.events <- e:
		return true
	case <-a.done:
		return false
	}
}

func (a *acceleratorDispatcher) close() {
	a.mu.Lock()
	if !a.closed {
		a.closed = true
		close(a.events)
	}
	a.mu.Unlock()
	<-a.done
}

func (a *acceleratorDispatcher) run() {
	defer close(a.done)
	s := dispatchActorState{jobs: map[string]dispatchJob{}, queues: map[string][]string{}, inflight: map[string]bool{}, offered: map[string]bool{}, calibratedSlots: map[string]int{}, startedAt: map[string]time.Time{}, meanSeconds: map[string]float64{}, switchCost: map[string]float64{}, modelLoadCost: map[string]float64{}, failedUntil: map[string]time.Time{}, failedReason: map[string]string{}, failureCount: map[string]int{}, switchGeneration: uint64(time.Now().UnixNano())}
	for event := range a.events {
		now := a.now()
		shouldPlan := true
		switch e := event.(type) {
		case JobArrived:
			if e.ID == "" || e.Model == "" {
				continue
			}
			if _, exists := s.jobs[e.ID]; exists {
				continue
			}
			if e.EnqueuedAt.IsZero() {
				e.EnqueuedAt = now
			}
			s.jobs[e.ID] = dispatchJob{model: e.Model, enqueued: e.EnqueuedAt, estimatedSeconds: e.EstimatedSeconds}
			s.queues[e.Model] = append(s.queues[e.Model], e.ID)
		case JobCancelled:
			dispatchForget(&s, e.ID)
		case JobAdmissionRejected:
			delete(s.offered, e.ID)
			shouldPlan = false
		case JobLeaseGranted, JobStarted:
			id := ""
			switch v := e.(type) {
			case JobLeaseGranted:
				id = v.ID
			case JobStarted:
				id = v.ID
			}
			if _, ok := s.jobs[id]; ok {
				delete(s.offered, id)
				s.inflight[id] = true
				if _, exists := s.startedAt[id]; !exists {
					s.startedAt[id] = now
				}
				j := s.jobs[id]
				s.queues[j.model] = removeDispatchID(s.queues[j.model], id)
			}
		case JobCompleted:
			if j, ok := s.jobs[e.ID]; ok {
				if started := s.startedAt[e.ID]; !started.IsZero() && now.After(started) {
					seconds := now.Sub(started).Seconds()
					old := s.meanSeconds[j.model]
					if old <= 0 {
						old = seconds
					}
					s.meanSeconds[j.model] = old*.8 + seconds*.2
				}
			}
			dispatchForget(&s, e.ID)
		case JobFailed:
			dispatchForget(&s, e.ID)
		case DispatchSwitchDone:
			if e.Model == s.switching && (e.Generation == 0 || e.Generation == s.switchGeneration) {
				s.switchIssued = false
				if e.OK {
					if !s.switchSince.IsZero() && now.After(s.switchSince) {
						seconds := now.Sub(s.switchSince).Seconds()
						key := s.resident + "\x00" + e.Model
						old := s.switchCost[key]
						if old <= 0 {
							old = seconds
						}
						s.switchCost[key] = old*.8 + seconds*.2
					}
					s.resident = e.Model
					if a.onSwitchSuccess != nil {
						a.onSwitchSuccess(e.Model)
					}
					// Loading a different model invalidates the old runtime sample.
					// Admission can immediately use the model's calibrated slot count
					// while a fresh router sample is collected.
					s.metricsAt = time.Time{}
					if calibrated := s.calibratedSlots[e.Model]; calibrated > 0 {
						s.slots = calibrated
					}
					s.busy = 0
					s.switching = ""
					s.switchSince = time.Time{}
				} else if e.LoadFailed {
					// Exponential route/model circuit breaker. A deterministic route/model
					// jitter spreads retries without making fake-clock behavior flaky.
					s.failureCount[e.Model]++
					duration := dispatchFailureBackoff(a.target, e.Model, s.failureCount[e.Model])
					s.failedUntil[e.Model] = now.Add(duration)
					s.failedReason[e.Model] = e.Err
					a.log.Warn("dispatch model load failed", "route", a.target, "model", e.Model, "retry_at", s.failedUntil[e.Model].UTC(), "error", e.Err)
					if a.onSwitchFailure != nil {
						a.onSwitchFailure(e.Model, s.failedUntil[e.Model], e.Err)
					}
					s.switching = ""
					s.switchSince = time.Time{}
				} else {
					// Capacity, policy, or a workload CAS race did not prove the model
					// unloadable on this route. Release the switch commitment without
					// opening the route/model circuit breaker.
					a.log.Info("dispatch switch admission rejected", "route", a.target, "model", e.Model, "reason", e.Err)
					s.switching = ""
					s.switchSince = time.Time{}
				}
				if a.onSwitchSettled != nil {
					a.onSwitchSettled(e.Generation)
				}
			} else {
				a.log.Warn("dispatch switch result ignored", "route", a.target, "model", e.Model, "generation", e.Generation, "expected_model", s.switching, "expected_generation", s.switchGeneration, "reason", "switch correlation mismatch")
				if a.onSwitchSettled != nil {
					a.onSwitchSettled(e.Generation)
				}
			}
		case DispatchTransitionStarted:
			if e.Model == s.switching {
				s.switchSince = now
			}
		case DispatchResidencySettled:
			if e.Model == s.switching {
				// The in-flight actor switch reports its correlated generation through
				// DispatchSwitchDone after admission finishes.
				break
			}
			if e.OK {
				if e.Tier == "hot_vram" {
					s.resident = e.Model
				} else if s.resident == e.Model {
					s.resident = ""
				}
				s.metricsAt = time.Time{}
			} else {
				// Uncorrelated residency failures include unloads, command-envelope
				// mismatches, offline nodes, and capacity/policy refusals. None prove
				// that load_model failed for this route/model, so they must not open
				// the dispatch load circuit breaker.
				a.log.Info("dispatch residency transition failed without load backoff", "route", a.target, "model", e.Model, "tier", e.Tier, "reason", e.Err)
			}
		case MetricsSample:
			if (s.resident == "" || e.Model == s.resident) && e.At.After(s.metricsAt) {
				s.metricsAt = e.At
				s.slots = max(0, e.Slots)
				s.busy = max(0, e.Busy)
			}
		case DispatchRebuild:
			offered := s.offered
			pendingStarted := s.startedAt
			switching, switchSince, switchIssued := s.switching, s.switchSince, s.switchIssued
			s.jobs = map[string]dispatchJob{}
			s.queues = map[string][]string{}
			s.inflight = map[string]bool{}
			s.offered = map[string]bool{}
			s.startedAt = map[string]time.Time{}
			s.resident = e.Resident
			s.calibratedSlots = e.CalibratedSlots
			if s.calibratedSlots == nil {
				s.calibratedSlots = map[string]int{}
			}
			s.switching, s.switchSince, s.switchIssued = switching, switchSince, switchIssued
			s.modelLoadCost = e.LoadCosts
			s.failedUntil = e.FailedUntil
			if s.failedUntil == nil {
				s.failedUntil = map[string]time.Time{}
			}
			s.failedReason = e.FailedReason
			if s.failedReason == nil {
				s.failedReason = map[string]string{}
			}
			s.failureCount = e.FailureCount
			if s.failureCount == nil {
				s.failureCount = map[string]int{}
			}
			for _, job := range e.Waiting {
				if job.ID == "" || job.Model == "" {
					continue
				}
				if job.EnqueuedAt.IsZero() {
					job.EnqueuedAt = now
				}
				s.jobs[job.ID] = dispatchJob{model: job.Model, enqueued: job.EnqueuedAt, estimatedSeconds: job.EstimatedSeconds}
				s.queues[job.Model] = append(s.queues[job.Model], job.ID)
			}
			for _, id := range e.InFlight {
				if id.ID != "" && id.Model != "" {
					if id.EnqueuedAt.IsZero() {
						id.EnqueuedAt = now
					}
					s.jobs[id.ID] = dispatchJob{model: id.Model, enqueued: id.EnqueuedAt}
					s.inflight[id.ID] = true
					if started := pendingStarted[id.ID]; !started.IsZero() {
						s.startedAt[id.ID] = started
					} else {
						s.startedAt[id.ID] = now
					}
					s.queues[id.Model] = removeDispatchID(s.queues[id.Model], id.ID)
				}
			}
			for id := range offered {
				if _, ok := s.jobs[id]; ok && !s.inflight[id] {
					s.offered[id] = true
				}
			}
		case DispatchTimer:
			if !e.At.IsZero() {
				now = e.At
			}
		case DispatchRouteQuarantined:
			s.quarantined = e.Quarantined
		case dispatchBarrier:
			shouldPlan = false
			close(e.done)
		}
		if shouldPlan {
			a.plan(now, &s)
		}
	}
}

func dispatchForget(s *dispatchActorState, id string) {
	if j, ok := s.jobs[id]; ok {
		delete(s.jobs, id)
		s.queues[j.model] = removeDispatchID(s.queues[j.model], id)
	}
	delete(s.inflight, id)
	delete(s.offered, id)
	delete(s.startedAt, id)
}

func removeDispatchID(ids []string, id string) []string {
	for i, v := range ids {
		if v == id {
			return append(ids[:i], ids[i+1:]...)
		}
	}
	return ids
}

func (a *acceleratorDispatcher) plan(now time.Time, s *dispatchActorState) {
	if s.quarantined {
		return
	}
	if s.switching != "" {
		if len(s.inflight) == 0 && a.onSwitch != nil && !s.switchIssued {
			oldest := oldestDispatchID(s.queues[s.switching], s.jobs)
			if oldest != "" {
				s.switchIssued = true
				s.switchGeneration++
				a.onSwitch(s.switching, oldest, s.switchGeneration)
			}
		}
		return
	}
	challenger, queuedWork, ageSeconds := "", 0.0, 0.0
	for model, queue := range s.queues {
		if model == s.resident || len(queue) == 0 {
			continue
		}
		if s.failedUntil[model].After(now) {
			a.log.Info("dispatch switch candidate skipped", "route", a.target, "challenger", model, "retry_at", s.failedUntil[model].UTC(), "reason", s.failedReason[model])
			continue
		}
		oldest := oldestDispatchTime(queue, s.jobs)
		age := now.Sub(oldest).Seconds()
		mean := s.meanSeconds[model]
		if mean <= 0 {
			mean = 30
		}
		work := 0.0
		for _, id := range queue {
			if job, ok := s.jobs[id]; ok && job.estimatedSeconds > 0 {
				work += job.estimatedSeconds
			} else {
				work += mean
			}
		}
		cost := s.switchCost[s.resident+"\x00"+model]
		if cost <= 0 {
			cost = s.modelLoadCost[model]
		}
		if cost <= 0 {
			cost = a.config.SwitchCostSeconds
		}
		idleRoute := len(s.inflight) == 0 && len(s.queues[s.resident]) == 0
		wins := len(queue) > 1 && work >= 2*cost
		aged := age >= float64(a.config.MaxWaitSeconds)
		if idleRoute {
			cost = 0
		}
		a.log.Info("dispatch switch decision", "route", a.target, "resident", s.resident, "challenger", model, "queued_work_seconds", work, "switch_cost_seconds", cost, "oldest_age_seconds", age, "age_limit_seconds", a.config.MaxWaitSeconds, "idle_route", idleRoute, "economic_win", wins, "age_override", aged)
		if (idleRoute || wins || aged) && (challenger == "" || age > ageSeconds) {
			challenger, queuedWork, ageSeconds = model, work, age
		}
	}
	if challenger != "" {
		s.switching, s.switchSince, s.switchIssued = challenger, now, false
		if len(s.inflight) == 0 && a.onSwitch != nil {
			oldest := oldestDispatchID(s.queues[challenger], s.jobs)
			if oldest != "" {
				s.switchIssued = true
				s.switchGeneration++
				a.onSwitch(challenger, oldest, s.switchGeneration)
			}
		}
		return
	}
	waiting := len(s.queues[s.resident])
	age := -1
	if !s.metricsAt.IsZero() {
		age = max(0, int(now.Sub(s.metricsAt).Milliseconds()))
	}
	stale := s.metricsAt.IsZero() || now.Sub(s.metricsAt) > a.config.MetricsStaleAfter
	effectiveSlots := s.slots
	if stale {
		if calibrated := s.calibratedSlots[s.resident]; calibrated > 0 {
			effectiveSlots = calibrated
		}
	}
	budget := effectiveSlots
	if !stale && effectiveSlots > 0 {
		budget = effectiveSlots + int(math.Ceil(float64(effectiveSlots)*a.config.EngineQueueFactor))
	}
	inflight := len(s.inflight)
	offered := len(s.offered)
	used := inflight + offered
	if !stale && s.busy > inflight {
		used = s.busy + offered
	}
	reason := "no_waiting"
	ids := []string{}
	if waiting > 0 {
		switch {
		case s.resident == "":
			reason = "resident_unknown"
		case effectiveSlots <= 0:
			reason = "zero_slots"
		case used >= budget:
			reason = "budget_full"
		default:
			if stale {
				reason = "calibrated_slots_fallback"
			} else {
				reason = "resident_budget_available"
			}
			headroom := budget - used
			for _, id := range s.queues[s.resident] {
				if len(ids) >= headroom {
					break
				}
				if _, ok := s.jobs[id]; ok && !s.inflight[id] && !s.offered[id] {
					ids = append(ids, id)
					s.offered[id] = true
				}
			}
			if len(ids) > 0 {
				if stale {
					reason = "dispatch_calibrated_slots_fallback"
				} else {
					reason = "dispatch_resident"
				}
			}
		}
	}
	_ = queuedWork
	// Log decisions that change something; an idle route re-decides on every
	// 250 ms sample and logged ~345k identical lines a day.
	if key := fmt.Sprint(s.resident, waiting, inflight, offered, budget, reason, effectiveSlots, s.busy); len(ids) > 0 || key != a.lastDecision {
		a.lastDecision = key
		a.log.Info("dispatch decision", "route", a.target, "model", s.resident, "waiting", waiting, "inflight", inflight, "offered", offered, "budget", budget, "sample_age_ms", age, "reason", reason, "slots", effectiveSlots, "busy", s.busy)
	}
	if len(ids) > 0 && a.onAdmit != nil {
		a.onAdmit(ids)
	}
}

func oldestDispatchID(ids []string, jobs map[string]dispatchJob) string {
	oldest := ""
	for _, id := range ids {
		if _, ok := jobs[id]; !ok {
			continue
		}
		if oldest == "" || jobs[id].enqueued.Before(jobs[oldest].enqueued) || jobs[id].enqueued.Equal(jobs[oldest].enqueued) && id < oldest {
			oldest = id
		}
	}
	return oldest
}

func oldestDispatchTime(ids []string, jobs map[string]dispatchJob) time.Time {
	id := oldestDispatchID(ids, jobs)
	if id == "" {
		return time.Time{}
	}
	return jobs[id].enqueued
}
