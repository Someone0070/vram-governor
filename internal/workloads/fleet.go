package workloads

import (
	"context"
	"sort"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/trace"
)

type FleetCard struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	BusyShare    float64  `json:"busy_share"`
	Models       []string `json:"models"`
	Targets      []string `json:"targets"`
	UsedVRAMMB   int64    `json:"used_vram_mb"`
	FreeVRAMMB   int64    `json:"free_vram_mb"`
	SwitchMedian *float64 `json:"switch_median_seconds"`
	SwitchP90    *float64 `json:"switch_p90_seconds"`
}
type FleetQueue struct {
	Model      string  `json:"model"`
	Queued     int     `json:"queued"`
	OldestWait float64 `json:"oldest_wait_seconds"`
	Running    int     `json:"running"`
}
type FleetGap struct {
	CardID       string    `json:"card_id"`
	FromModel    string    `json:"from_model"`
	ToModel      string    `json:"to_model"`
	EndedAt      time.Time `json:"ended_at"`
	FirstTokenAt time.Time `json:"first_token_at"`
	Seconds      float64   `json:"seconds"`
}
type FleetFailure struct {
	At    time.Time `json:"at"`
	Model string    `json:"model"`
	Class string    `json:"class"`
	Error string    `json:"error"`
}
type FleetLoad struct {
	Model         string  `json:"model"`
	Count         int     `json:"count"`
	MedianSeconds float64 `json:"median_seconds"`
}
type Fleet struct {
	PromptCache        map[string]CacheMetrics `json:"prompt_cache"`
	RAM                any                     `json:"ram"`
	Planner            map[string]any          `json:"planner,omitempty"`
	ActiveCalibrations map[string]any          `json:"active_calibrations,omitempty"`
	Since              time.Time               `json:"since"`
	Until              time.Time               `json:"until"`
	Cards              []FleetCard             `json:"cards"`
	Queue              []FleetQueue            `json:"queue"`
	SwitchGaps         []FleetGap              `json:"switch_gaps"`
	SwitchMedian       *float64                `json:"switch_median_seconds"`
	SwitchP90          *float64                `json:"switch_p90_seconds"`
	FailureCounts      map[string]int          `json:"failure_counts"`
	Failures           []FleetFailure          `json:"failures"`
	Loads              []FleetLoad             `json:"loads"`
}

// FleetSnapshot uses one clock reading supplied by the caller. Historical reads
// use the indexed completion range; active demand includes work older than it.
func (m *Manager) FleetSnapshot(ctx context.Context, backing store.TraceStore, nodes []*domain.Node, now time.Time, window time.Duration) (Fleet, error) {
	rows := []store.TraceRow{}
	if err := trace.Walk(ctx, backing, now.Add(-window), now, func(row store.TraceRow) error { rows = append(rows, row); return nil }); err != nil {
		return Fleet{}, err
	}
	active, err := backing.ListFleetActive(ctx)
	if err != nil {
		return Fleet{}, err
	}
	rows = append(rows, active...)
	loads, err := backing.ListFleetLoads(ctx, now.Add(-window), now)
	if err != nil {
		return Fleet{}, err
	}
	targets := []Target{}
	if m != nil {
		targets = m.Targets()
	}
	ids := []string{}
	for _, node := range nodes {
		for _, a := range node.Accelerators {
			ids = fleetAppendUnique(ids, a.ID)
		}
	}
	for _, target := range targets {
		for _, id := range targetAccelerators(target) {
			ids = fleetAppendUnique(ids, id)
		}
	}
	seen := map[string]bool{}
	for _, row := range rows {
		seen[row.Workload.Request.ID] = true
		for _, id := range trace.FromRow(row).AcceleratorIDs {
			ids = fleetAppendUnique(ids, id)
		}
	}
	anchors, err := backing.ListFleetAnchors(ctx, now.Add(-window), ids)
	if err != nil {
		return Fleet{}, err
	}
	for _, row := range anchors {
		if !seen[row.Workload.Request.ID] {
			rows = append(rows, row)
		}
	}
	result := AggregateFleet(now, window, nodes, targets, rows, loads)
	if m != nil {
		result.PromptCache = m.CacheMetrics(now, window)
	}
	return result, nil
}

type fleetInterval struct {
	start, end time.Time
	model      string
	firstToken *time.Time
}

// AggregateFleet is deterministic and merges overlapping reservations per card.
// Unknown first-token measurements do not become fabricated switch gaps.
func AggregateFleet(now time.Time, window time.Duration, nodes []*domain.Node, targets []Target, rows []store.TraceRow, loads []*domain.ResidencyTransition) Fleet {
	since := now.Add(-window)
	out := Fleet{Since: since, Until: now, Cards: []FleetCard{}, Queue: []FleetQueue{}, SwitchGaps: []FleetGap{}, FailureCounts: map[string]int{}, Failures: []FleetFailure{}, Loads: []FleetLoad{}}
	cards := map[string]*FleetCard{}
	intervals := map[string][]fleetInterval{}
	queues := map[string]*FleetQueue{}
	card := func(id string) *FleetCard {
		if cards[id] == nil {
			cards[id] = &FleetCard{ID: id, Name: id, Models: []string{}, Targets: []string{}}
		}
		return cards[id]
	}
	for _, node := range nodes {
		for _, a := range node.Accelerators {
			c := card(a.ID)
			c.Name = a.Model
			c.UsedVRAMMB = a.VRAMUsedMB
			c.FreeVRAMMB = a.VRAMFreeMB
		}
	}
	targetMap := map[string]Target{}
	for _, target := range targets {
		targetMap[target.ID] = target
		for _, id := range targetAccelerators(target) {
			c := card(id)
			for _, model := range target.ResidentModels {
				c.Models = fleetAppendUnique(c.Models, model)
				c.Targets = fleetAppendUnique(c.Targets, target.ID)
			}
		}
	}
	for _, row := range rows {
		w := row.Workload
		r := trace.FromRow(row)
		if w.CancellationOwner == "" && !terminalFleetStatus(w.Status) {
			q := queues[r.Model]
			if q == nil {
				q = &FleetQueue{Model: r.Model}
				queues[r.Model] = q
			}
			if w.Status == domain.WorkloadRunning {
				q.Running++
			} else {
				q.Queued++
				q.OldestWait = max(q.OldestWait, now.Sub(w.CreatedAt).Seconds())
			}
		}
		if terminalFleetStatus(w.Status) && w.Status != domain.WorkloadSucceeded && w.FinishedAt != nil && !w.FinishedAt.Before(since) && w.FinishedAt.Before(now) {
			out.FailureCounts[r.ErrorClass]++
			out.Failures = append(out.Failures, FleetFailure{*w.FinishedAt, r.Model, r.ErrorClass, fleetErrorSummary(w, r.ErrorClass)})
		}
		var firstToken *time.Time
		if w.Execution != nil && w.Execution.Performance != nil && w.Execution.Performance.TTFTMS > 0 && r.StartedAt != nil {
			at := r.StartedAt.Add(time.Duration(w.Execution.Performance.TTFTMS * float64(time.Millisecond)))
			if !at.After(now) && (w.FinishedAt == nil || !at.After(*w.FinishedAt)) {
				firstToken = &at
			}
		}
		facts := row.Reservations
		if len(facts) == 0 && r.StartedAt != nil {
			ids := r.AcceleratorIDs
			if t, ok := targetMap[r.TargetID]; ok {
				ids = targetAccelerators(t)
			}
			facts = []store.TraceReservation{{AdmittedAt: *r.StartedAt, ReleasedAt: w.FinishedAt, Model: r.Model, TargetID: r.TargetID, AcceleratorIDs: ids}}
		}
		for i, fact := range facts {
			end := now
			if fact.ReleasedAt != nil {
				end = *fact.ReleasedAt
			} else if w.FinishedAt != nil {
				end = *w.FinishedAt
			} else if i+1 < len(facts) {
				end = facts[i+1].AdmittedAt
			}
			token := firstToken
			if i != len(facts)-1 {
				token = nil
			}
			for _, id := range fact.AcceleratorIDs {
				if id == "" {
					continue
				}
				c := card(id)
				intervals[id] = append(intervals[id], fleetInterval{fact.AdmittedAt, end, fact.Model, token})
				if w.Status == domain.WorkloadRunning && i == len(facts)-1 && fact.ReleasedAt == nil {
					c.Models = fleetAppendUnique(c.Models, fact.Model)
					c.Targets = fleetAppendUnique(c.Targets, fact.TargetID)
				}
			}
		}
	}
	allGaps := []float64{}
	for id, c := range cards {
		jobs := intervals[id]
		sort.Slice(jobs, func(i, j int) bool {
			if jobs[i].start.Equal(jobs[j].start) {
				return jobs[i].end.Before(jobs[j].end)
			}
			return jobs[i].start.Before(jobs[j].start)
		})
		busy := time.Duration(0)
		var start, end time.Time
		for _, job := range jobs {
			a, b := job.start, job.end
			if a.Before(since) {
				a = since
			}
			if b.After(now) {
				b = now
			}
			if !b.After(a) {
				continue
			}
			if end.IsZero() {
				start, end = a, b
			} else if !a.After(end) {
				if b.After(end) {
					end = b
				}
			} else {
				busy += end.Sub(start)
				start, end = a, b
			}
		}
		if !end.IsZero() {
			busy += end.Sub(start)
		}
		if window > 0 {
			c.BusyShare = min(1, float64(busy)/float64(window))
		}
		gaps := []float64{}
		// The next model must begin after the entire previous model cohort ended.
		var previous *fleetInterval
		for i := range jobs {
			job := &jobs[i]
			if previous != nil && previous.model != job.model && !job.start.Before(previous.end) && job.firstToken != nil && !job.firstToken.Before(since) && job.firstToken.Before(now) && !job.firstToken.Before(previous.end) {
				seconds := job.firstToken.Sub(previous.end).Seconds()
				gaps = append(gaps, seconds)
				allGaps = append(allGaps, seconds)
				out.SwitchGaps = append(out.SwitchGaps, FleetGap{id, previous.model, job.model, previous.end, *job.firstToken, seconds})
			}
			if previous == nil || job.end.After(previous.end) {
				previous = job
			}
		}
		c.SwitchMedian = percentile(gaps, .5)
		c.SwitchP90 = percentile(gaps, .9)
		sort.Strings(c.Models)
		sort.Strings(c.Targets)
		out.Cards = append(out.Cards, *c)
	}
	out.SwitchMedian = percentile(allGaps, .5)
	out.SwitchP90 = percentile(allGaps, .9)
	for _, q := range queues {
		out.Queue = append(out.Queue, *q)
	}
	durations := map[string][]float64{}
	for _, load := range loads {
		if load.Status == domain.ResidencyTransitionSucceeded && load.ToTier == domain.ResidencyHotVRAM && load.StartedAt != nil && load.FinishedAt != nil && !load.FinishedAt.Before(since) && load.FinishedAt.Before(now) && !load.FinishedAt.Before(*load.StartedAt) {
			durations[load.Model] = append(durations[load.Model], load.FinishedAt.Sub(*load.StartedAt).Seconds())
		}
	}
	for model, seconds := range durations {
		out.Loads = append(out.Loads, FleetLoad{model, len(seconds), *percentile(seconds, .5)})
	}
	sort.Slice(out.Cards, func(i, j int) bool { return out.Cards[i].ID < out.Cards[j].ID })
	sort.Slice(out.Queue, func(i, j int) bool { return out.Queue[i].Model < out.Queue[j].Model })
	sort.Slice(out.Loads, func(i, j int) bool { return out.Loads[i].Model < out.Loads[j].Model })
	sort.SliceStable(out.Failures, func(i, j int) bool { return out.Failures[i].At.After(out.Failures[j].At) })
	if len(out.Failures) > 5 {
		out.Failures = out.Failures[:5]
	}
	sort.Slice(out.SwitchGaps, func(i, j int) bool {
		if out.SwitchGaps[i].FirstTokenAt.Equal(out.SwitchGaps[j].FirstTokenAt) {
			return out.SwitchGaps[i].CardID < out.SwitchGaps[j].CardID
		}
		return out.SwitchGaps[i].FirstTokenAt.Before(out.SwitchGaps[j].FirstTokenAt)
	})
	return out
}
func fleetAppendUnique(values []string, value string) []string {
	if value == "" {
		return values
	}
	for _, v := range values {
		if v == value {
			return values
		}
	}
	return append(values, value)
}
func terminalFleetStatus(s domain.WorkloadStatus) bool {
	return s == domain.WorkloadSucceeded || s == domain.WorkloadFailed || s == domain.WorkloadCancelled || s == domain.WorkloadRejected
}
func percentile(values []float64, p float64) *float64 {
	if len(values) == 0 {
		return nil
	}
	v := append([]float64(nil), values...)
	sort.Float64s(v)
	pos := p * float64(len(v)-1)
	lo := int(pos)
	result := v[lo]
	if lo+1 < len(v) {
		result += (v[lo+1] - v[lo]) * (pos - float64(lo))
	}
	return &result
}

// Backend errors may echo requests or credentials. Show a short classified
// description instead of putting arbitrary backend response text on the page.
func fleetErrorSummary(w *domain.Workload, class string) string {
	switch class {
	case "cancelled-by-restart":
		return "Controller restarted; prior client or execution lost"
	case "cancelled-by-client":
		return "Stream client disconnected"
	case "requeue":
		return "Execution interrupted and requeued"
	case "capacity":
		return "Admission blocked by capacity or reservation policy"
	case "backend":
		return "Backend or runtime execution failed"
	}
	if w.Status == domain.WorkloadCancelled {
		return "Workload cancelled"
	}
	return "Workload failed or rejected"
}
