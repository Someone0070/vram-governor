package workloads

import (
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"
)

// DispatchActorConfig opts selected routes into resident-model fast admission.
type DispatchActorConfig struct {
	Enabled           bool
	Routes            []string
	EngineQueueFactor float64
	MetricsStaleAfter time.Duration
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
	return c
}

type DispatchEvent interface{ dispatchEvent() }

type JobArrived struct {
	ID, Model  string
	EnqueuedAt time.Time
}

func (JobArrived) dispatchEvent() {}

type JobCancelled struct{ ID string }

func (JobCancelled) dispatchEvent() {}

type JobAdmissionRejected struct{ ID string }

func (JobAdmissionRejected) dispatchEvent() {}

type DispatchRebuild struct {
	Resident string
	Waiting  []JobArrived
	InFlight []JobArrived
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

type dispatchBarrier struct{ done chan struct{} }

func (dispatchBarrier) dispatchEvent() {}

type dispatchJob struct {
	model    string
	enqueued time.Time
}

type dispatchActorState struct {
	jobs        map[string]dispatchJob
	queues      map[string][]string
	inflight    map[string]bool
	resident    string
	slots, busy int
	metricsAt   time.Time
}

type acceleratorDispatcher struct {
	lastDecision string // only touched by the actor goroutine
	target       string
	config       DispatchActorConfig
	log          *slog.Logger
	events       chan DispatchEvent
	done         chan struct{}
	onAdmit      func([]string)
	now          func() time.Time
	mu           sync.Mutex
	closed       bool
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
	s := dispatchActorState{jobs: map[string]dispatchJob{}, queues: map[string][]string{}, inflight: map[string]bool{}}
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
			s.jobs[e.ID] = dispatchJob{model: e.Model, enqueued: e.EnqueuedAt}
			s.queues[e.Model] = append(s.queues[e.Model], e.ID)
		case JobCancelled:
			dispatchForget(&s, e.ID)
		case JobAdmissionRejected:
			delete(s.inflight, e.ID)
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
				s.inflight[id] = true
				j := s.jobs[id]
				s.queues[j.model] = removeDispatchID(s.queues[j.model], id)
			}
		case JobCompleted:
			dispatchForget(&s, e.ID)
		case JobFailed:
			dispatchForget(&s, e.ID)
		case MetricsSample:
			if (s.resident == "" || e.Model == s.resident) && e.At.After(s.metricsAt) {
				s.metricsAt = e.At
				s.slots = max(0, e.Slots)
				s.busy = max(0, e.Busy)
			}
		case DispatchRebuild:
			pending := s.inflight
			s.jobs = map[string]dispatchJob{}
			s.queues = map[string][]string{}
			s.inflight = map[string]bool{}
			s.resident = e.Resident
			for _, job := range e.Waiting {
				if job.ID == "" || job.Model == "" {
					continue
				}
				if job.EnqueuedAt.IsZero() {
					job.EnqueuedAt = now
				}
				s.jobs[job.ID] = dispatchJob{model: job.Model, enqueued: job.EnqueuedAt}
				s.queues[job.Model] = append(s.queues[job.Model], job.ID)
			}
			for _, id := range e.InFlight {
				if id.ID != "" && id.Model != "" {
					if id.EnqueuedAt.IsZero() {
						id.EnqueuedAt = now
					}
					s.jobs[id.ID] = dispatchJob{model: id.Model, enqueued: id.EnqueuedAt}
					s.inflight[id.ID] = true
					s.queues[id.Model] = removeDispatchID(s.queues[id.Model], id.ID)
				}
			}
			for id := range pending {
				if _, ok := s.jobs[id]; ok && !s.inflight[id] {
					s.inflight[id] = true
				}
			}
		case DispatchTimer:
			if !e.At.IsZero() {
				now = e.At
			}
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
	waiting := len(s.queues[s.resident])
	age := -1
	if !s.metricsAt.IsZero() {
		age = max(0, int(now.Sub(s.metricsAt).Milliseconds()))
	}
	budget := 0
	if s.slots > 0 {
		budget = s.slots + int(math.Ceil(float64(s.slots)*a.config.EngineQueueFactor))
	}
	inflight := len(s.inflight)
	stale := s.metricsAt.IsZero() || now.Sub(s.metricsAt) > a.config.MetricsStaleAfter
	reason := "no_waiting"
	ids := []string{}
	if waiting > 0 {
		switch {
		case s.resident == "":
			reason = "resident_unknown"
		case stale:
			reason = "metrics_stale"
		case s.slots <= 0:
			reason = "zero_slots"
		case inflight >= budget:
			reason = "budget_full"
		default:
			reason = "resident_budget_available"
			headroom := budget - inflight
			for _, id := range s.queues[s.resident] {
				if len(ids) >= headroom {
					break
				}
				if _, ok := s.jobs[id]; ok && !s.inflight[id] {
					ids = append(ids, id)
					s.inflight[id] = true
				}
			}
			if len(ids) > 0 {
				reason = "dispatch_resident"
			}
		}
	}
	// Log decisions that change something; an idle route re-decides on every
	// 250 ms sample and logged ~345k identical lines a day.
	if key := fmt.Sprint(s.resident, waiting, inflight, budget, reason, s.slots, s.busy); len(ids) > 0 || key != a.lastDecision {
		a.lastDecision = key
		a.log.Info("dispatch decision", "route", a.target, "model", s.resident, "waiting", waiting, "inflight", inflight, "budget", budget, "sample_age_ms", age, "reason", reason, "slots", s.slots, "busy", s.busy)
	}
	if len(ids) > 0 && a.onAdmit != nil {
		a.onAdmit(ids)
	}
}
