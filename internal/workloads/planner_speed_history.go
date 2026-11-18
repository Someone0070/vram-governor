package workloads

import (
	"sort"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
	"vram-governor/internal/trace"
)

// observedConcurrency is the maximum simultaneous request overlap, not the
// number of requests that overlapped at any point in a long-running request.
func observedConcurrency(job trace.Record, rows []trace.Record) int {
	if job.StartedAt == nil || job.FinishedAt == nil {
		return 0
	}
	type event struct {
		at    time.Time
		delta int
	}
	var events []event
	for _, r := range rows {
		if r.TargetID != job.TargetID || r.StartedAt == nil {
			continue
		}
		end := job.FinishedAt
		if r.FinishedAt != nil && r.FinishedAt.Before(*end) {
			end = r.FinishedAt
		}
		start := *r.StartedAt
		if start.Before(*job.StartedAt) {
			start = *job.StartedAt
		}
		if !start.Before(*end) {
			continue
		}
		events = append(events, event{start, 1}, event{*end, -1})
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].at.Equal(events[j].at) {
			return events[i].delta < events[j].delta
		}
		return events[i].at.Before(events[j].at)
	})
	active, peak := 0, 0
	for _, e := range events {
		active += e.delta
		peak = max(peak, active)
	}
	return peak
}

// concurrencyIndex answers observedConcurrency for every job of a history in
// O(n log n): rescanning the whole history per job (and copying each large
// trace.Record) was 14% of the controller's CPU at ~19k jobs/day (2026-11-18).
type concurrencyIndex map[string]struct {
	at     []time.Time // distinct event times, ascending
	active []int       // overlap holding from at[k] until at[k+1]
}

func newConcurrencyIndex(rows []trace.Record) concurrencyIndex {
	type event struct {
		at    time.Time
		delta int
	}
	byTarget := map[string][]event{}
	for i := range rows {
		r := &rows[i]
		if r.StartedAt == nil || r.FinishedAt != nil && !r.StartedAt.Before(*r.FinishedAt) {
			continue // empty intervals overlap nothing
		}
		byTarget[r.TargetID] = append(byTarget[r.TargetID], event{*r.StartedAt, 1})
		if r.FinishedAt != nil {
			byTarget[r.TargetID] = append(byTarget[r.TargetID], event{*r.FinishedAt, -1})
		}
	}
	index := concurrencyIndex{}
	for target, events := range byTarget {
		sort.Slice(events, func(i, j int) bool { return events[i].at.Before(events[j].at) })
		steps := index[target]
		active := 0
		for i, e := range events {
			active += e.delta
			if i+1 < len(events) && events[i+1].at.Equal(e.at) {
				continue // the state after every event at one instant
			}
			steps.at = append(steps.at, e.at)
			steps.active = append(steps.active, active)
		}
		index[target] = steps
	}
	return index
}

// peak equals observedConcurrency(job, rows) for the rows the index was built from.
func (x concurrencyIndex) peak(job *trace.Record) int {
	if job.StartedAt == nil || job.FinishedAt == nil || !job.StartedAt.Before(*job.FinishedAt) {
		return 0
	}
	steps, ok := x[job.TargetID]
	if !ok {
		return 0
	}
	start, end := *job.StartedAt, *job.FinishedAt
	k := sort.Search(len(steps.at), func(k int) bool { return steps.at[k].After(start) })
	peak := 0
	if k > 0 {
		peak = steps.active[k-1]
	}
	for ; k < len(steps.at) && steps.at[k].Before(end); k++ {
		peak = max(peak, steps.active[k])
	}
	return peak
}

// Caller holds planner.mu. Rebuild recent samples from raw timings, replacing
// old speed rows rather than double-counting the same execution.
func (m *Manager) repairedPlannerSpeedsLocked(records []capability.Record, history []trace.Record) []capability.Record {
	out := append([]capability.Record(nil), records...)
	byID := map[string]int{}
	for i, r := range out {
		byID[r.ID] = i
	}
	var concurrency concurrencyIndex
	for i := range history {
		r := &history[i]
		p, ok := m.planner.jobMeasurements[r.ID]
		// Only finished jobs carry a completed measurement; an unfinished row
		// (no FinishedAt) panicked here while planner.mu was held, which then
		// deadlocked the pass cleanup and every reader of planner state.
		if !ok || p.PromptTPS <= 0 || p.DecodeTPS <= 0 || r.TargetID == "" || r.FinishedAt == nil {
			continue
		}
		if concurrency == nil {
			concurrency = newConcurrencyIndex(history)
		}
		n := concurrency.peak(r)
		id := "speed:" + r.ID
		index, exists := byID[id]
		if exists && out[index].Speed != nil {
			n = max(n, out[index].Speed.Concurrency)
		}
		if n < 1 {
			continue
		}
		speed := capability.SpeedObservation{Model: r.Model, TargetID: r.TargetID, Concurrency: n, PromptTPS: p.PromptTPS, DecodeTPS: p.DecodeTPS, Learned: n == 1}
		if exists && out[index].Speed != nil {
			speed.PredictedSeconds = out[index].Speed.PredictedSeconds
			speed.ActualSeconds = out[index].Speed.ActualSeconds
		}
		record := capability.Record{ID: id, At: *r.FinishedAt, Kind: "speed", Speed: &speed}
		if exists {
			out[index] = record
		} else {
			out = append(out, record)
		}
	}
	return out
}

// PlacementPredictionCheck is a bounded current-model backtest. Historical rows
// do not contain an admission-time forecast, so the basis is explicit.
type PlacementPredictionCheck struct {
	Model       string                  `json:"model"`
	PlacementID string                  `json:"placement_id"`
	Basis       string                  `json:"basis"`
	Ratio       capability.Distribution `json:"predicted_over_actual"`
	Unknown     int                     `json:"unknown"`
	Jobs        []JobPredictionCheck    `json:"jobs"`
}
type JobPredictionCheck struct {
	JobID            string  `json:"job_id"`
	Basis            string  `json:"basis"`
	Concurrency      int     `json:"concurrency"`
	PredictedSeconds float64 `json:"predicted_seconds"`
	ActualSeconds    float64 `json:"actual_seconds"`
	Ratio            float64 `json:"predicted_over_actual"`
}

func (m *Manager) plannerPlacementChecks() []PlacementPredictionCheck {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	history := make([]trace.Record, 0, len(m.planner.historyRows))
	for _, r := range m.planner.historyRows {
		history = append(history, r)
	}
	records := m.repairedPlannerSpeedsLocked(m.planner.capRecords, history)
	concurrency := map[string]int{}
	forecasts := map[string]capability.SpeedObservation{}
	for _, r := range records {
		if r.Speed != nil {
			concurrency[r.ID] = r.Speed.Concurrency
			forecasts[r.ID] = *r.Speed
		}
	}
	placements := append([]planner.Placement(nil), m.planner.snapshotCache.Candidates...)
	placements = append(placements, m.planner.snapshotCache.Placements...)
	groups := map[string]*PlacementPredictionCheck{}
	ratios := map[string][]float64{}
	for _, r := range history {
		measured, ok := m.planner.jobMeasurements[r.ID]
		if !ok || measured.DurationMS <= 0 {
			continue
		}
		key := r.TargetID + "/" + r.Model
		group := groups[key]
		if group == nil {
			group = &PlacementPredictionCheck{Model: r.Model, PlacementID: r.TargetID, Basis: "per_job_basis", Jobs: []JobPredictionCheck{}}
			groups[key] = group
		}
		n := concurrency["speed:"+r.ID]
		predicted, known := 0.0, false
		for _, p := range placements {
			if p.ID == r.TargetID && p.Model == r.Model {
				predicted, known = planner.JobDuration(p, float64(measured.PromptTokens), float64(measured.CompletionTokens), n)
				break
			}
		}
		basis := "current_model_backtest"
		forecast := forecasts["speed:"+r.ID]
		if forecast.PredictedSeconds > 0 {
			predicted, known, basis = forecast.PredictedSeconds, true, "pre_observation_model"
		}
		if !known {
			group.Unknown++
			continue
		}
		actual := measured.DurationMS / 1000
		ratio := predicted / actual
		group.Jobs = append(group.Jobs, JobPredictionCheck{r.ID, basis, n, predicted, actual, ratio})
		ratios[key] = append(ratios[key], ratio)
	}
	out := []PlacementPredictionCheck{}
	for key, g := range groups {
		g.Ratio = capability.Measure(ratios[key])
		sort.Slice(g.Jobs, func(i, j int) bool { return g.Jobs[i].JobID < g.Jobs[j].JobID })
		out = append(out, *g)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].PlacementID == out[j].PlacementID {
			return out[i].Model < out[j].Model
		}
		return out[i].PlacementID < out[j].PlacementID
	})
	return out
}
