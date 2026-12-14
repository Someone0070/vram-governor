// Package sim replays content-free trace arrivals on a modeled fleet.
package sim

import (
	"fmt"
	"math"
	"sort"
	"vram-governor/internal/planner"
	"vram-governor/internal/trace"
)

type BusyPeriod struct {
	Start    float64 `json:"start"`
	Finish   float64 `json:"finish"`
	Makespan float64 `json:"makespan"`
}
type Metrics struct {
	TraceRejected    []string           `json:"trace_rejected,omitempty"`
	Jobs             []JobResult        `json:"jobs,omitempty"`
	UnplacedCount    int                `json:"unplaced_count"`
	UnplacedExamples []UnplacedJob      `json:"unplaced_examples"`
	MedianQueueWait  float64            `json:"median_queue_wait"`
	MedianService    float64            `json:"median_service"`
	P90Service       float64            `json:"p90_service"`
	Policy           string             `json:"policy"`
	BusyPeriods      []BusyPeriod       `json:"busy_periods"`
	Makespan         float64            `json:"makespan"`
	MeanQueueWait    float64            `json:"mean_queue_wait"`
	P90QueueWait     float64            `json:"p90_queue_wait"`
	CardBusyShare    map[string]float64 `json:"card_busy_share"`
	Switches         int                `json:"switches"`
	Unplaced         []string           `json:"unplaced"`
}
type task struct {
	job     planner.Job
	arrival float64
	started float64
	done    bool
}

// materialize applies only the portion of a previous plan that has happened.
// Future switches are cancelled when a new arrival or completion replans.
func materialize(base planner.Snapshot, plan planner.Plan, elapsed float64) planner.Snapshot {
	s := planner.Canonical(base)
	for ni := range s.Nodes {
		for ci := range s.Nodes[ni].Cards {
			c := &s.Nodes[ni].Cards[ci]
			c.AvailableAfter = math.Max(0, c.AvailableAfter-elapsed)
		}
	}
	for i := range s.Placements {
		s.Placements[i].LoadingSeconds = math.Max(0, s.Placements[i].LoadingSeconds-elapsed)
	}
	actions := append([]planner.Action(nil), plan.Actions...)
	sort.SliceStable(actions, func(i, j int) bool { return actions[i].Start < actions[j].Start })
	for _, a := range actions {
		if a.Start > math.Nextafter(elapsed, math.Inf(1)) {
			continue
		}
		if a.From != "" {
			next := s.Placements[:0]
			for _, p := range s.Placements {
				if p.ID == a.From && p.Model == a.Model {
					for ni := range s.Nodes {
						if s.Nodes[ni].ID != p.NodeID {
							continue
						}
						for ci := range s.Nodes[ni].Cards {
							c := &s.Nodes[ni].Cards[ci]
							for _, card := range p.Cards {
								if c.ID == card {
									c.AvailableAfter = math.Max(c.AvailableAfter, a.Finish-elapsed)
								}
							}
						}
					}
				} else {
					next = append(next, p)
				}
			}
			s.Placements = next
		}
		if a.To != "" && a.Kind != "keep" {
			for _, h := range plan.Holds {
				if h.Placement.ID != a.To || h.Placement.Model != a.Model {
					continue
				}
				p := h.Placement
				p.LoadingSeconds = math.Max(0, a.Finish-elapsed)
				next := s.Placements[:0]
				for _, old := range s.Placements {
					if old.ID != p.ID || old.Model != p.Model {
						next = append(next, old)
					}
				}
				s.Placements = append(next, p)
				break
			}
		}
	}
	s.Jobs = nil
	return s
}

// Replay advances only to arrivals, planned starts, phase boundaries, or job
// completions. Both policies see the same arrivals and token estimates.
func Replay(fleet planner.Snapshot, arrivals []trace.Arrival, policy string) (Metrics, error) {
	if policy != "planner" && policy != "today" {
		return Metrics{}, fmt.Errorf("unknown policy %q", policy)
	}
	a := append([]trace.Arrival(nil), arrivals...)
	sort.SliceStable(a, func(i, j int) bool { return a[i].Offset < a[j].Offset })
	result := Metrics{Policy: policy, BusyPeriods: []BusyPeriod{}, CardBusyShare: map[string]float64{}, Unplaced: []string{}}
	for _, n := range fleet.Nodes {
		for _, c := range n.Cards {
			result.CardBusyShare[c.ID] = 0
		}
	}
	tasks := []*task{}
	for _, j := range fleet.Jobs {
		tasks = append(tasks, &task{job: j, started: -1})
	}
	now, nextArrival, period := 0.0, 0, -1.0
	planAt := 0.0
	base := fleet
	var plan planner.Plan
	var waits []float64
	countedSwitches := map[string]bool{}
	replan := true
	for {
		for nextArrival < len(a) && a[nextArrival].Offset.Seconds() <= math.Nextafter(now, math.Inf(1)) {
			v := a[nextArrival]
			output := v.MaxOutput
			if output <= 0 {
				sum, count := 0, 0
				for _, observed := range a {
					if observed.Model == v.Model && observed.MaxOutput > 0 {
						sum += observed.MaxOutput
						count++
					}
				}
				if count > 0 {
					output = int(math.Ceil(float64(sum) / float64(count)))
				}
			}
			j := planner.Job{ID: fmt.Sprintf("arrival-%06d", nextArrival), Model: v.Model, PromptTokens: float64(max(0, v.PromptTokens)), OutputTokens: float64(output), Context: int(max(0, v.PromptTokens)) + output, Priority: v.Priority}
			tasks = append(tasks, &task{job: j, arrival: now, started: -1})
			nextArrival++
			replan = true
		}
		live := []planner.Job{}
		for _, t := range tasks {
			if !t.done {
				live = append(live, t.job)
			}
		}
		if len(live) == 0 {
			if period >= 0 {
				result.BusyPeriods = append(result.BusyPeriods, BusyPeriod{period, now, now - period})
				period = -1
			}
			if nextArrival == len(a) {
				break
			}
			now = a[nextArrival].Offset.Seconds()
			continue
		}
		if period < 0 {
			period = now
		}
		if replan {
			snapshot := materialize(base, plan, now-planAt)
			snapshot.Jobs = live
			base = snapshot
			planAt = now
			if policy == "planner" {
				plan = planner.Search(snapshot)
			} else {
				plan = planner.Keep(snapshot)
			}
			for _, id := range plan.Unplaced {
				for _, t := range tasks {
					if t.job.ID == id && !t.done {
						t.done = true
						result.Unplaced = append(result.Unplaced, id)
					}
				}
			}

			replan = false
		}
		byID := map[string]*task{}
		for _, t := range tasks {
			if !t.done {
				byID[t.job.ID] = t
			}
		}
		active := map[string][]*task{}
		next := math.Inf(1)
		if nextArrival < len(a) {
			next = a[nextArrival].Offset.Seconds()
		}
		for _, as := range plan.Assignments {
			t := byID[as.JobID]
			if t == nil {
				continue
			}
			start := planAt + as.Start
			if start > math.Nextafter(now, math.Inf(1)) {
				next = math.Min(next, start)
				continue
			}
			active[as.PlacementID] = append(active[as.PlacementID], t)
			if t.started < 0 {
				t.started = now
				waits = append(waits, now-t.arrival)
			}
			t.job.Running = true
			t.job.PlacementID = as.PlacementID
		}
		rates := map[string][2]float64{}
		busy := map[string]bool{}
		for _, h := range plan.Holds {
			p := h.Placement
			jobs := active[p.ID]
			np, nd := 0, 0
			for _, t := range jobs {
				if t.job.Model != p.Model {
					continue
				}
				if t.job.PromptTokens > 0 {
					np++
				} else {
					nd++
				}
			}
			pr, dr := 0.0, 0.0
			if np > 0 {
				pr = planner.Rate(p, np, true) / float64(np)
			}
			if nd > 0 {
				dr = planner.Rate(p, nd, false) / float64(nd)
			}
			for _, t := range jobs {
				if t.job.Model != p.Model {
					continue
				}
				if t.job.PromptTokens > 0 && pr > 0 {
					rates[t.job.ID] = [2]float64{pr, 0}
					next = math.Min(next, now+t.job.PromptTokens/pr)
				} else if dr > 0 {
					rates[t.job.ID] = [2]float64{0, dr}
					next = math.Min(next, now+t.job.OutputTokens/dr)
				}
			}
			if len(jobs) > 0 {
				for _, c := range p.Cards {
					busy[c] = true
				}
			}
		}
		for _, action := range plan.Actions {
			start, end := planAt+action.Start, planAt+action.Finish
			if start <= math.Nextafter(now, math.Inf(1)) && action.To != "" && action.Kind != "keep" {
				key := fmt.Sprintf("%s/%s/%.9f", action.Model, action.To, start)
				if !countedSwitches[key] {
					countedSwitches[key] = true
					result.Switches++
				}
			}
			if start > math.Nextafter(now, math.Inf(1)) {
				next = math.Min(next, start)
			}
			if end > math.Nextafter(now, math.Inf(1)) {
				next = math.Min(next, end)
			}
			if start <= math.Nextafter(now, math.Inf(1)) && end > math.Nextafter(now, math.Inf(1)) {
				placements := base.Placements
				for _, h := range plan.Holds {
					placements = append(append([]planner.Placement(nil), placements...), h.Placement)
				}
				for _, p := range placements {
					if p.Model == action.Model && (p.ID == action.From || p.ID == action.To) {
						for _, c := range p.Cards {
							busy[c] = true
						}
					}
				}
			}
		}
		if math.IsInf(next, 1) {
			for _, t := range tasks {
				if !t.done {
					t.done = true
					result.Unplaced = append(result.Unplaced, t.job.ID)
				}
			}
			replan = true
			continue
		}
		dt := math.Max(0, next-now)
		for c := range busy {
			result.CardBusyShare[c] += dt
		}
		for id, r := range rates {
			t := byID[id]
			if r[0] > 0 && t.job.PromptTokens/r[0] <= dt {
				t.job.PromptTokens = 0
			} else {
				t.job.PromptTokens = math.Max(0, t.job.PromptTokens-r[0]*dt)
			}
			if r[1] > 0 && t.job.OutputTokens/r[1] <= dt {
				t.job.OutputTokens = 0
			} else {
				t.job.OutputTokens = math.Max(0, t.job.OutputTokens-r[1]*dt)
			}
			if t.job.PromptTokens <= 0 && t.job.OutputTokens <= 0 {
				t.done = true
				replan = true
			}
		}
		now = next
	}
	result.Makespan = now
	if now > 0 {
		for c := range result.CardBusyShare {
			result.CardBusyShare[c] /= now
		}
	}
	sort.Float64s(waits)
	for _, v := range waits {
		result.MeanQueueWait += v
	}
	if len(waits) > 0 {
		result.MeanQueueWait /= float64(len(waits))
		result.P90QueueWait = waits[int(math.Ceil(.9*float64(len(waits))))-1]
	}
	sort.Strings(result.Unplaced)
	return result, nil
}
