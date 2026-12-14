package sim

import (
	"fmt"
	"math"
	"sort"
	"vram-governor/internal/planner"
	"vram-governor/internal/trace"
)

type JobResult struct {
	ID        string   `json:"id"`
	Model     string   `json:"model"`
	Placement string   `json:"placement"`
	Cards     []string `json:"cards"`
	Arrival   float64  `json:"arrival"`
	Start     float64  `json:"start"`
	Finish    float64  `json:"finish"`
	Wait      float64  `json:"wait"`
	Service   float64  `json:"service"`
}
type UnplacedJob struct {
	ID     string `json:"id"`
	Model  string `json:"model"`
	Reason string `json:"reason"`
}
type Distribution struct {
	Median float64 `json:"median"`
	P90    float64 `json:"p90"`
}
type Validation struct {
	MissingSimulated       []string           `json:"missing_simulated,omitempty"`
	ObservationSeconds     float64            `json:"observation_seconds"`
	Jobs                   int                `json:"jobs"`
	ActualWait             Distribution       `json:"actual_wait"`
	SimulatedWait          Distribution       `json:"simulated_wait"`
	ActualService          Distribution       `json:"actual_service"`
	SimulatedService       Distribution       `json:"simulated_service"`
	ActualCardBusyShare    map[string]float64 `json:"actual_card_busy_share"`
	SimulatedCardBusyShare map[string]float64 `json:"simulated_card_busy_share"`
	PerJob                 []JobValidation    `json:"per_job,omitempty"`
}
type JobValidation struct {
	ID               string  `json:"id"`
	ActualWait       float64 `json:"actual_wait"`
	ActualService    float64 `json:"actual_service"`
	SimulatedWait    float64 `json:"simulated_wait"`
	SimulatedService float64 `json:"simulated_service"`
}
type interval struct{ start, end float64 }

func union(v []interval) float64 {
	sort.Slice(v, func(i, j int) bool {
		if v[i].start == v[j].start {
			return v[i].end < v[j].end
		}
		return v[i].start < v[j].start
	})
	total, end := 0.0, math.Inf(-1)
	for _, x := range v {
		total += max(0, x.end-max(end, x.start))
		end = max(end, x.end)
	}
	return total
}
func distribution(v []float64) Distribution { return Distribution{quantile(v, .5), quantile(v, .9)} }

// duration predicts from aggregate evidence, never this record's elapsed time.
// Concurrency points contain aggregate throughput; service is per request.
func (e Evidence) duration(r trace.Record, p *planner.Placement, n int) float64 {
	key := e.Observed[r.ID]
	if r.CompletionTokens > 0 && finite(p.DecodeTPS) && (r.PromptTokens <= 0 || finite(p.PromptTPS)) {
		raw := float64(r.CompletionTokens) / (planner.Rate(*p, n, false) / float64(n))
		if r.PromptTokens > 0 {
			raw += float64(r.PromptTokens) / (planner.Rate(*p, n, true) / float64(n))
		}
		scale := 1.0
		nearest := math.MaxInt
		bestCount := math.MaxInt
		for count, v := range e.Scales[p.ID] {
			if finite(v) && (abs(count-n) < nearest || abs(count-n) == nearest && count < bestCount) {
				nearest = abs(count - n)
				bestCount = count
				scale = v
			}
		}
		return raw * scale
	}
	samples := e.Samples[p.ID][outcome(r)]
	if len(samples) == 0 {
		keys := []string{}
		for k := range e.Samples[p.ID] {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			samples = append(samples, e.Samples[p.ID][k]...)
		}
	}
	if len(samples) > 0 {
		return quantile(samples, .5)
	}
	// Prospective jobs without completions use their request bound only when
	// never served. A measured zero-output failure is an opaque service.
	if key == "" && r.MaxOutput > 0 && finite(p.DecodeTPS) {
		return float64(r.MaxOutput) / p.DecodeTPS
	}
	return math.Inf(1)
}
func abs(v int) int {
	if v < 0 {
		return -v
	}
	return v
}
func overlaps(a, b *planner.Placement) bool {
	if a.NodeID != b.NodeID {
		return false
	}
	for _, x := range a.Cards {
		for _, y := range b.Cards {
			if x == y {
				return true
			}
		}
	}
	return false
}

// ReplayRecords is a non-preemptive event replay. Today retains observed
// routing, with predicted queueing and service. Planner chooses the earliest
// predicted completion through bounded planner.Search on the same fleet.
// Running work is never restarted
// or moved. Candidate eligibility and per-job service scores are cached once;
// dispatch performs bounded candidate scans, without wall-clock budgets,
// polling or full-fleet search at token phase boundaries.
func ReplayRecords(e Evidence, records []trace.Record, policy string) (Metrics, error) {
	if policy != "today" && policy != "planner" {
		return Metrics{}, fmt.Errorf("unknown policy %q", policy)
	}
	result := Metrics{Policy: policy, BusyPeriods: []BusyPeriod{}, CardBusyShare: map[string]float64{}, Unplaced: []string{}, Jobs: []JobResult{}, UnplacedExamples: []UnplacedJob{}}
	for _, node := range e.Fleet.Nodes {
		for _, card := range node.Cards {
			result.CardBusyShare[card.ID] = 0
		}
	}
	if len(records) == 0 {
		return result, nil
	}
	rows := append([]trace.Record(nil), records...)
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].Arrival.Equal(rows[j].Arrival) {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Arrival.Before(rows[j].Arrival)
	})
	origin := rows[0].Arrival
	type option struct {
		p         *planner.Placement
		durations []float64
	}
	options := make([][]option, len(rows))
	reasons := make([]string, len(rows))
	for i, r := range rows {
		reasons[i] = "no candidate with measured service evidence for model"
		for pi := range e.Fleet.Candidates {
			p := &e.Fleet.Candidates[pi]
			if p.Model != r.Model {
				continue
			}
			if policy == "today" && e.Observed[r.ID] != "" && e.Observed[r.ID] != p.ID {
				continue
			}
			need := max(r.ContextTokens, int(r.PromptTokens+r.CompletionTokens))
			if p.MaxContext > 0 && need > p.MaxContext {
				reasons[i] = "context exceeds measured placement fit"
				continue
			}
			if p.Slots < 1 {
				continue
			}
			d := make([]float64, p.Slots+1)
			for n := 1; n <= p.Slots; n++ {
				d[n] = e.duration(r, p, n)
			}
			if !finite(d[1]) {
				continue
			}
			options[i] = append(options[i], option{p, d})
		}
	}
	type running struct {
		row           int
		p             *planner.Placement
		start, finish float64
		durations     []float64
		duration      float64
	}
	active := []running{}
	rescale := func(now float64) {
		counts := map[string]int{}
		for _, a := range active {
			counts[a.p.ID]++
		}
		for i := range active {
			a := &active[i]
			d := a.durations[counts[a.p.ID]]
			from := max(now, a.start)
			if finite(a.duration) && d != a.duration {
				a.finish = from + max(0, a.finish-from)*d/a.duration
				a.duration = d
			}
		}
	}
	pending := []int{}
	residents := map[string]*planner.Placement{}
	busy := map[string][]interval{}
	// The earliest observed placement on each card is initially resident. This
	// boundary condition does not make future switches free.
	initial := []trace.Record{}
	for _, r := range rows {
		if served(r) {
			initial = append(initial, r)
		}
	}
	sort.SliceStable(initial, func(i, j int) bool {
		if initial[i].StartedAt.Equal(*initial[j].StartedAt) {
			return initial[i].ID < initial[j].ID
		}
		return initial[i].StartedAt.Before(*initial[j].StartedAt)
	})
	initialized := map[string]bool{}
	for _, r := range initial {
		target := r.TargetID
		if initialized[target] {
			continue
		}
		for pi := range e.Fleet.Candidates {
			p := &e.Fleet.Candidates[pi]
			if p.ID == e.Observed[r.ID] {
				residents[p.ID] = p
				initialized[target] = true
				break
			}
		}
	}

	now := 0.0
	nextArrival := 0
	period := -1.0
	for nextArrival < len(rows) || len(pending) > 0 || len(active) > 0 {
		// Completions precede arrivals at equal timestamps (half-open intervals).
		remaining := active[:0]
		for _, a := range active {
			if a.finish <= math.Nextafter(now, math.Inf(1)) {
				r := rows[a.row]
				arrival := r.Arrival.Sub(origin).Seconds()
				result.Jobs = append(result.Jobs, JobResult{r.ID, r.Model, a.p.ID, a.p.Cards, arrival, a.start, a.finish, a.start - arrival, a.finish - a.start})
			} else {
				remaining = append(remaining, a)
			}
		}
		active = remaining
		rescale(now)
		if len(active) == 0 && len(pending) == 0 && period >= 0 && (nextArrival == len(rows) || rows[nextArrival].Arrival.Sub(origin).Seconds() > math.Nextafter(now, math.Inf(1))) {
			result.BusyPeriods = append(result.BusyPeriods, BusyPeriod{period, now, now - period})
			period = -1
		}
		for nextArrival < len(rows) && rows[nextArrival].Arrival.Sub(origin).Seconds() <= math.Nextafter(now, math.Inf(1)) {
			i := nextArrival
			nextArrival++
			if rows[i].Status == "rejected" && rows[i].StartedAt == nil {
				result.TraceRejected = append(result.TraceRejected, rows[i].ID)
				continue
			}
			if period < 0 {
				period = now
			}
			if len(options[i]) == 0 {
				result.Unplaced = append(result.Unplaced, rows[i].ID)
				result.UnplacedExamples = append(result.UnplacedExamples, UnplacedJob{rows[i].ID, rows[i].Model, reasons[i]})
			} else {
				pending = append(pending, i)
			}
		}
		// FIFO admissions; independent cards may pass a blocked head of queue.
		rest := pending[:0]
		for _, i := range pending {
			best := -1
			bestFinish := math.Inf(1)
			bestStart, load := now, 0.0
			deferred := false
			dispatch := planner.Snapshot{Nodes: e.Fleet.Nodes, Jobs: []planner.Job{{ID: rows[i].ID, Model: rows[i].Model, Context: 1, OutputTokens: 1}}}
			choices := map[string]int{}
			starts := map[string]float64{}
			loads := map[string]float64{}
			blocked := map[string]bool{}
			for oi, o := range options[i] {
				p := o.p
				n := 1
				ready := now
				conflictReady := now
				usedContext := 0
				for _, a := range active {
					if a.p.ID == p.ID {
						n++
						usedContext += max(rows[a.row].ContextTokens, int(rows[a.row].PromptTokens+rows[a.row].CompletionTokens))
						ready = max(ready, a.start)
					} else if overlaps(p, a.p) {
						ready = max(ready, a.finish)
						conflictReady = max(conflictReady, a.finish)
					}
				}
				if policy == "planner" && n > 1 && n <= p.Slots {
					concurrentFinish := ready + o.durations[n]
					serialStart := ready
					for _, a := range active {
						if a.p.ID == p.ID {
							from := max(now, a.start)
							concurrentFinish = max(concurrentFinish, from+max(0, a.finish-from)*a.durations[n]/a.duration)
							serialStart = max(serialStart, a.finish)
						}
					}
					// The core planner can prefer less batching. Do not admit a new job if
					// its measured concurrency point makes the entire drain slower than
					// finishing the current batch and then serving it alone.
					if concurrentFinish > math.Nextafter(serialStart+o.durations[1], math.Inf(1)) {
						ready = serialStart
						conflictReady = serialStart
						n = 1
						usedContext = 0
					}
				}
				if n > p.Slots || usedContext+max(rows[i].ContextTokens, int(rows[i].PromptTokens+rows[i].CompletionTokens)) > p.Context {
					continue
				}
				setup := 0.0
				if _, warm := residents[p.ID]; !warm {
					setup = p.LoadSeconds
					if !finite(setup) {
						continue
					}
				}
				finish := ready + setup + o.durations[n]
				if policy == "planner" {
					// Encode the cached candidate-specific service as one unit of work.
					// Planner sees real card sets and load costs; active jobs reserve their
					// remaining intervals through candidate readiness and cannot be migrated.
					normalized := *p
					normalized.Slots = 1
					normalized.Context = 1
					normalized.MaxContext = 1
					normalized.Curve = nil
					normalized.DecodeTPS = 1 / o.durations[n]
					normalized.PromptTPS = 0
					normalized.LoadSeconds = setup + ready - now
					if _, warm := residents[p.ID]; warm {
						normalized.LoadingSeconds = ready - now
						dispatch.Placements = append(dispatch.Placements, normalized)
					}
					dispatch.Candidates = append(dispatch.Candidates, normalized)
					choices[p.ID] = oi
					starts[p.ID] = ready + setup
					loads[p.ID] = setup
					blocked[p.ID] = conflictReady > math.Nextafter(now, math.Inf(1))
				}
				if finish < math.Nextafter(bestFinish, math.Inf(-1)) {
					best, bestFinish, bestStart, load = oi, finish, ready+setup, setup
					deferred = conflictReady > math.Nextafter(now, math.Inf(1))
				}
			}
			if policy == "planner" && !deferred && len(dispatch.Candidates) > 0 {
				var decision planner.Plan
				decision = planner.Search(dispatch)
				if len(decision.Assignments) > 0 {
					as := decision.Assignments[0]
					best = choices[as.PlacementID]
					bestStart = starts[as.PlacementID]
					bestFinish = now + as.Finish
					load = loads[as.PlacementID]
					deferred = blocked[as.PlacementID]
				}
			}
			if best < 0 {
				if len(active) > 0 {
					rest = append(rest, i)
					continue
				}
				result.Unplaced = append(result.Unplaced, rows[i].ID)
				result.UnplacedExamples = append(result.UnplacedExamples, UnplacedJob{rows[i].ID, rows[i].Model, "load cost unknown; no resident measured placement"})
				continue
			}
			if deferred {
				rest = append(rest, i)
				continue
			}
			p := options[i][best].p
			if load > 0 {
				result.Switches++
				for id, old := range residents {
					if overlaps(p, old) && (e.Targets[p.ID] == "" || e.Targets[old.ID] == "" || e.Targets[p.ID] == e.Targets[old.ID]) {
						delete(residents, id)
					}
				}
				residents[p.ID] = p
			}
			chosenDurations := options[i][best].durations
			n := 1
			for _, a := range active {
				if a.p.ID == p.ID {
					n++
				}
			}
			active = append(active, running{i, p, bestStart, bestFinish, chosenDurations, chosenDurations[n]})
			rescale(now)

		}
		pending = rest
		if len(active) == 0 && len(pending) == 0 && period >= 0 {
			if now > period {
				result.BusyPeriods = append(result.BusyPeriods, BusyPeriod{period, now, now - period})
			}
			period = -1
		}
		next := math.Inf(1)
		if nextArrival < len(rows) {
			next = rows[nextArrival].Arrival.Sub(origin).Seconds()
		}
		for _, a := range active {
			next = min(next, a.finish)
		}
		if math.IsInf(next, 1) {
			if period >= 0 {
				result.BusyPeriods = append(result.BusyPeriods, BusyPeriod{period, now, now - period})
				period = -1
			}
			break
		}
		if next <= now {
			return result, fmt.Errorf("replay made no progress at %.9f", now)
		}
		now = next
	}
	if period >= 0 {
		result.BusyPeriods = append(result.BusyPeriods, BusyPeriod{period, now, now - period})
	}
	result.Makespan = now
	for _, j := range result.Jobs {
		for _, c := range j.Cards {
			busy[c] = append(busy[c], interval{j.Start, j.Finish})
		}
	}
	for card, v := range busy {
		if now > 0 {
			result.CardBusyShare[card] = union(v) / now
		}
	}
	waits, services := []float64{}, []float64{}
	for _, j := range result.Jobs {
		waits = append(waits, j.Wait)
		services = append(services, j.Service)
		result.MeanQueueWait += j.Wait
	}
	if len(waits) > 0 {
		result.MeanQueueWait /= float64(len(waits))
	}
	result.P90QueueWait = quantile(waits, .9)
	result.MedianQueueWait = quantile(waits, .5)
	result.MedianService = quantile(services, .5)
	result.P90Service = quantile(services, .9)
	result.UnplacedCount = len(result.Unplaced)
	sort.Strings(result.Unplaced)
	sort.Slice(result.UnplacedExamples, func(i, j int) bool { return result.UnplacedExamples[i].ID < result.UnplacedExamples[j].ID })
	sort.Slice(result.Jobs, func(i, j int) bool { return result.Jobs[i].ID < result.Jobs[j].ID })
	if len(result.Jobs) == 0 && len(result.Unplaced) == len(rows) && len(rows) > 0 {
		return result, fmt.Errorf("every job is unplaced (%d): no usable placement/service/load evidence", len(result.Unplaced))
	}
	return result, nil
}

// Validate compares paired jobs. Actual busy time is the union of service
// intervals per physical card, so shared requests never double-count it.
// Both shares use the actual trace observation window. Simulated intervals
// are clipped to that window; an overrun cannot dilute actual utilization.
func Validate(records []trace.Record, simulated Metrics) Validation {
	v := Validation{ActualCardBusyShare: map[string]float64{}, SimulatedCardBusyShare: map[string]float64{}, PerJob: []JobValidation{}}
	if len(records) == 0 {
		return v
	}
	origin := records[0].Arrival
	for _, r := range records {
		if r.Arrival.Before(origin) {
			origin = r.Arrival
		}
	}
	horizon := 0.0
	byID := map[string]JobResult{}
	for _, j := range simulated.Jobs {
		byID[j.ID] = j
	}
	busy := map[string][]interval{}
	simBusy := map[string][]interval{}
	for _, r := range records {
		horizon = max(horizon, r.Arrival.Sub(origin).Seconds())
		if r.FinishedAt != nil {
			horizon = max(horizon, r.FinishedAt.Sub(origin).Seconds())
		}
		if !served(r) {
			continue
		}
		start, end := r.StartedAt.Sub(origin).Seconds(), r.FinishedAt.Sub(origin).Seconds()
		for _, c := range r.AcceleratorIDs {
			busy[c] = append(busy[c], interval{start, end})
		}
	}
	aw, as, sw, ss := []float64{}, []float64{}, []float64{}, []float64{}
	for _, r := range records {
		if !served(r) {
			continue
		}
		j, ok := byID[r.ID]
		if !ok {
			v.MissingSimulated = append(v.MissingSimulated, r.ID)
			continue
		}
		wait, service := r.StartedAt.Sub(r.Arrival).Seconds(), r.FinishedAt.Sub(*r.StartedAt).Seconds()
		v.PerJob = append(v.PerJob, JobValidation{r.ID, wait, service, j.Wait, j.Service})
		aw = append(aw, wait)
		as = append(as, service)
		sw = append(sw, j.Wait)
		ss = append(ss, j.Service)
	}
	for _, j := range simulated.Jobs {
		for _, c := range j.Cards {
			if end := min(horizon, j.Finish); end > max(0, j.Start) {
				simBusy[c] = append(simBusy[c], interval{max(0, j.Start), end})
			}
		}
	}
	for c := range simulated.CardBusyShare {
		v.ActualCardBusyShare[c] = 0
		v.SimulatedCardBusyShare[c] = 0
	}
	if horizon > 0 {
		for c, iv := range busy {
			v.ActualCardBusyShare[c] = union(iv) / horizon
		}
		for c, iv := range simBusy {
			v.SimulatedCardBusyShare[c] = union(iv) / horizon
		}
	}
	v.ObservationSeconds = horizon
	sort.Strings(v.MissingSimulated)
	v.Jobs = len(aw)
	v.ActualWait = distribution(aw)
	v.ActualService = distribution(as)
	v.SimulatedWait = distribution(sw)
	v.SimulatedService = distribution(ss)
	sort.Slice(v.PerJob, func(i, j int) bool { return v.PerJob[i].ID < v.PerJob[j].ID })
	return v
}
