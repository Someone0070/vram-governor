package sim

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
	"vram-governor/internal/trace"
)

// Evidence contains only aggregate measurements. Replay never uses a job's
// observed start or finish to schedule it or to supply its service duration.
// Opaque services (speech, embeddings, errors) use duration medians by outcome.
type Evidence struct {
	Fleet    planner.Snapshot
	Observed map[string]string
	Targets  map[string]string
	Samples  map[string]map[string][]float64
	Scales   map[string]map[int]float64
}

func quantile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	v := append([]float64(nil), values...)
	sort.Float64s(v)
	if q == .5 {
		n := len(v)
		if n%2 == 0 {
			return (v[n/2-1] + v[n/2]) / 2
		}
		return v[n/2]
	}
	return v[max(0, int(math.Ceil(q*float64(len(v))))-1)]
}
func finite(v float64) bool { return v > 0 && !math.IsInf(v, 0) && !math.IsNaN(v) }
func served(r trace.Record) bool {
	return r.StartedAt != nil && r.FinishedAt != nil && !r.FinishedAt.Before(*r.StartedAt) && len(r.AcceleratorIDs) > 0 && r.TargetID != "" && r.Model != ""
}
func cardKey(cards []string) string {
	v := append([]string(nil), cards...)
	sort.Strings(v)
	return strings.Join(v, ",")
}
func traceKey(r trace.Record) string {
	return r.TargetID + "/" + cardKey(r.AcceleratorIDs) + "/" + r.Model
}
func nodeFor(card string) string {
	if i := strings.LastIndex(card, "-gpu"); i > 0 {
		return card[:i]
	}
	return "trace"
}
func outcome(r trace.Record) string { return r.WorkloadType + "/" + string(r.Status) }

// normalizedViews resolves runtime-local device aliases only when calibration
// targets explicitly identify physical GPU indices on one observed fleet node.
// Ambiguous aliases are left unresolved, never invented as physical cards.
func normalizedViews(records []trace.Record, views []planner.CapabilityView) []planner.CapabilityView {
	nodes := map[string]map[string]bool{}
	for _, r := range records {
		for _, c := range r.AcceleratorIDs {
			n := nodeFor(c)
			if nodes[n] == nil {
				nodes[n] = map[string]bool{}
			}
			nodes[n][c] = true
		}
	}
	aliases := map[string]string{}
	ambiguous := map[string]bool{}
	for _, v := range views {
		for _, sp := range v.SpeedCurve {
			suffix := ""
			if i := strings.LastIndex(sp.TargetID, "gpus"); i >= 0 {
				suffix = sp.TargetID[i+4:]
			} else if i := strings.LastIndex(sp.TargetID, "gpu"); i >= 0 {
				suffix = sp.TargetID[i+3:]
			}
			if suffix == "" {
				continue
			}
			indices := strings.Split(suffix, "-")
			if len(indices) != len(v.Cards) {
				continue
			}
			matches := []string{}
			for n, cards := range nodes {
				ok := true
				for _, index := range indices {
					if !cards[n+"-gpu"+index] {
						ok = false
					}
				}
				if ok {
					matches = append(matches, n)
				}
			}
			if len(matches) != 1 {
				continue
			}
			for i, c := range v.Cards {
				if strings.Contains(c, "-gpu") {
					continue
				}
				physical := matches[0] + "-gpu" + indices[i]
				if old := aliases[c]; old != "" && old != physical {
					ambiguous[c] = true
				}
				aliases[c] = physical
			}
		}
	}
	out := make([]planner.CapabilityView, 0, len(views))
	for _, v := range views {
		v.Cards = append([]string(nil), v.Cards...)
		for i, c := range v.Cards {
			if aliases[c] != "" && !ambiguous[c] {
				v.Cards[i] = aliases[c]
			}
		}
		// Fit coefficients are keyed by the same card identities as Cards.
		devices := map[string]capability.Coefficients{}
		for c, b := range v.Fit.Devices {
			physical := c
			if aliases[c] != "" && !ambiguous[c] {
				physical = aliases[c]
			}
			devices[physical] = b
		}
		v.Fit.Devices = devices
		out = append(out, v)
	}
	return out
}

// BuildEvidence treats observed service as proof of feasibility on that exact
// target/card/model combination, even when the memory regression is unknown.
// Speeds are per-job medians grouped by peak observed overlap, converted to the
// aggregate curve representation used by planner.Rate. No cross-card speed is
// inferred from an unknown fit.
func BuildEvidence(records []trace.Record, views []planner.CapabilityView) Evidence {
	views = normalizedViews(records, views)
	e := Evidence{Observed: map[string]string{}, Targets: map[string]string{}, Samples: map[string]map[string][]float64{}, Scales: map[string]map[int]float64{}}
	rows := append([]trace.Record(nil), records...)
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].Arrival.Equal(rows[j].Arrival) {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Arrival.Before(rows[j].Arrival)
	})
	groups := map[string][]trace.Record{}
	jobs := []planner.Job{}
	for _, r := range rows {
		jobs = append(jobs, planner.Job{Model: r.Model, Context: max(1, r.ContextTokens, int(r.PromptTokens+r.CompletionTokens))})
		if served(r) {
			k := traceKey(r)
			groups[k] = append(groups[k], r)
			e.Observed[r.ID] = k
		}
	}
	nodes := planner.ExportNodes(views)
	inventory := map[string]map[string]planner.Card{}
	for _, n := range nodes {
		inventory[n.ID] = map[string]planner.Card{}
		for _, c := range n.Cards {
			inventory[n.ID][c.ID] = c
		}
	}
	for _, r := range rows {
		for _, id := range r.AcceleratorIDs {
			n := nodeFor(id)
			if inventory[n] == nil {
				inventory[n] = map[string]planner.Card{}
			}
			c := inventory[n][id]
			c.ID = id
			inventory[n][id] = c
		}
	}
	nodes = nil
	for id, cards := range inventory {
		n := planner.Node{ID: id}
		for _, c := range cards {
			n.Cards = append(n.Cards, c)
		}
		nodes = append(nodes, n)
	}
	e.Fleet.Nodes = planner.Canonical(planner.Snapshot{Nodes: nodes}).Nodes
	keys := []string{}
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	// Only the first start in a new target/model run measures a load. Later
	// overlapping starts belong to that same load, rather than new samples.
	starts := append([]trace.Record(nil), rows...)
	sort.SliceStable(starts, func(i, j int) bool {
		if starts[i].StartedAt == nil {
			return false
		}
		if starts[j].StartedAt == nil {
			return true
		}
		if starts[i].StartedAt.Equal(*starts[j].StartedAt) {
			if starts[i].Arrival.Equal(starts[j].Arrival) {
				return starts[i].ID < starts[j].ID
			}
			return starts[i].Arrival.Before(starts[j].Arrival)
		}
		return starts[i].StartedAt.Before(*starts[j].StartedAt)
	})
	last := map[string]trace.Record{}
	loadGaps := map[string][]float64{}
	for _, current := range starts {
		if !served(current) {
			continue
		}
		previous, ok := last[current.TargetID]
		last[current.TargetID] = current
		if !ok || previous.Model == current.Model || previous.FinishedAt.After(*current.StartedAt) {
			continue
		}
		end := current.StartedAt
		if current.AdmittedAt != nil && !current.AdmittedAt.After(*current.StartedAt) {
			end = current.AdmittedAt
		}
		start := current.Arrival
		if previous.FinishedAt.After(start) {
			start = *previous.FinishedAt
		}
		gap := end.Sub(start).Seconds()
		if finite(gap) {
			k := traceKey(current)
			loadGaps[k] = append(loadGaps[k], gap)
		}
	}

	type point struct{ prompt, decode, scale []float64 }
	for _, k := range keys {
		rs := groups[k]
		r := rs[0]
		e.Targets[k] = r.TargetID
		p := planner.Placement{ID: k, NodeID: nodeFor(r.AcceleratorIDs[0]), Cards: append([]string(nil), r.AcceleratorIDs...), Model: r.Model, Slots: 1, Context: 1, Efficiency: 1, PromptEvidence: 1, DecodeEvidence: 1, CurveEvidence: 1}
		by := map[int]*point{}
		allP, allD := []float64{}, []float64{}
		e.Samples[k] = map[string][]float64{}
		e.Scales[k] = map[int]float64{}
		for _, r := range rs {
			// Peak overlap uses half-open service intervals, not arrival proximity.
			type edge struct {
				at    float64
				delta int
			}
			edges := []edge{}
			for _, other := range rs {
				if other.StartedAt.Before(*r.FinishedAt) && other.FinishedAt.After(*r.StartedAt) {
					start := max(0, other.StartedAt.Sub(*r.StartedAt).Seconds())
					end := min(r.FinishedAt.Sub(*r.StartedAt).Seconds(), other.FinishedAt.Sub(*r.StartedAt).Seconds())
					edges = append(edges, edge{start, 1}, edge{end, -1})
				}
			}
			sort.Slice(edges, func(i, j int) bool {
				if edges[i].at == edges[j].at {
					return edges[i].delta < edges[j].delta
				}
				return edges[i].at < edges[j].at
			})
			n, active := 1, 0
			for _, v := range edges {
				active += v.delta
				n = max(n, active)
			}
			p.Slots = max(p.Slots, n)
			p.Context = max(p.Context, r.ContextTokens, int(r.PromptTokens+r.CompletionTokens))
			if by[n] == nil {
				by[n] = &point{}
			}
			b := by[n]
			if finite(r.PromptTPS) {
				b.prompt = append(b.prompt, r.PromptTPS)
				allP = append(allP, r.PromptTPS)
			}
			if finite(r.DecodeTPS) {
				b.decode = append(b.decode, r.DecodeTPS)
				allD = append(allD, r.DecodeTPS)
			}
			seconds := r.FinishedAt.Sub(*r.StartedAt).Seconds()
			e.Samples[k][outcome(r)] = append(e.Samples[k][outcome(r)], seconds)
			// Some exports report prompt and decode TPS over the same backend eval
			// interval. Calibrate their summed token estimate against measured service
			// at this concurrency rather than counting that interval twice.
			if r.CompletionTokens > 0 && finite(r.DecodeTPS) && (r.PromptTokens <= 0 || finite(r.PromptTPS)) && seconds > 0 {
				raw := float64(r.CompletionTokens) / r.DecodeTPS
				if r.PromptTokens > 0 {
					raw += float64(r.PromptTokens) / r.PromptTPS
				}
				b.scale = append(b.scale, seconds/raw)
			}
		}
		p.PromptTPS = quantile(allP, .5)
		p.DecodeTPS = quantile(allD, .5)
		ns := []int{}
		for n := range by {
			ns = append(ns, n)
		}
		sort.Ints(ns)
		for _, n := range ns {
			b := by[n]
			p.Curve = append(p.Curve, planner.Speed{Concurrency: n, PromptTPS: quantile(b.prompt, .5) * float64(n), DecodeTPS: quantile(b.decode, .5) * float64(n)})
			e.Scales[k][n] = quantile(b.scale, .5)
		}
		p.MaxContext = p.Context
		p.Context *= p.Slots
		p.LoadSeconds, p.LoadEvidence = planner.LoadEstimate(p.Model, p.Cards, views, "disk")
		gaps := loadGaps[k]
		if len(gaps) > 0 {
			p.LoadSeconds = quantile(gaps, .5)
			p.LoadEvidence = "trace:switch-gap"
		}
		// A proven resident with no switch measurement starts warm. The load cost
		// remains unknown; it is never represented as a measured zero-second load.
		e.Fleet.Candidates = append(e.Fleet.Candidates, p)
	}
	// Feed trace load measurements into the existing size-scaled estimator.
	// Preserve model identity bytes from capability, never fabricate model size.
	loadViews := append([]planner.CapabilityView(nil), views...)
	for _, p := range e.Fleet.Candidates {
		if p.LoadEvidence != "trace:switch-gap" {
			continue
		}
		v := planner.CapabilityView{Model: p.Model, Cards: p.Cards, LoadTime: map[string]float64{"disk": p.LoadSeconds}}
		for _, original := range views {
			if original.Model == p.Model && original.Identity.GGUF.Size > v.Identity.GGUF.Size {
				v.Identity = original.Identity
			}
		}
		loadViews = append(loadViews, v)
	}
	for i := range e.Fleet.Candidates {
		p := &e.Fleet.Candidates[i]
		if !finite(p.LoadSeconds) {
			p.LoadSeconds, p.LoadEvidence = planner.LoadEstimate(p.Model, p.Cards, loadViews, "disk")
		}
	}
	views = loadViews
	// Memory fits may safely extrapolate contexts and slots. Exact observed
	// capability configurations also establish feasibility without a regression.
	// Candidate generation depends on peak useful parallelism, not the total
	// number of arrivals across days. Repeating demand for every historical job
	// creates thousands of redundant slot configurations.
	demand := map[string]planner.Job{}
	counts := map[string]int{}
	limits := map[string]int{}
	for _, j := range jobs {
		d := demand[j.Model]
		d.Model = j.Model
		d.Context = max(d.Context, j.Context)
		demand[j.Model] = d
		counts[j.Model]++
	}
	for _, v := range views {
		limits[v.Model] = max(limits[v.Model], v.Config.Slots, 1)
	}
	for _, p := range e.Fleet.Candidates {
		limits[p.Model] = max(limits[p.Model], p.Slots)
	}
	models := []string{}
	for m := range demand {
		models = append(models, m)
	}
	sort.Strings(models)
	jobs = nil
	for _, m := range models {
		for n := 0; n < min(counts[m], max(1, limits[m])); n++ {
			jobs = append(jobs, demand[m])
		}
	}
	candidates := planner.Candidates(e.Fleet.Nodes, views, jobs, nil)
	for i, v := range views {
		if len(v.Cards) == 0 || v.Config.Context <= 0 {
			continue
		}
		physical := true
		for _, c := range v.Cards {
			if !strings.Contains(c, "-gpu") {
				physical = false
			}
		}
		if !physical {
			continue
		}
		p := planner.Placement{ID: fmt.Sprintf("capability-%03d", i), Model: v.Model, NodeID: nodeFor(v.Cards[0]), Cards: append([]string(nil), v.Cards...), Slots: max(1, v.Config.Slots), Context: v.Config.Context, MaxContext: v.Config.Context / max(1, v.Config.Slots), Efficiency: 1}
		p = planner.ResolveEstimates(p, views, "disk")
		if finite(p.DecodeTPS) || finite(p.PromptTPS) {
			candidates = append(candidates, p)
		}
	}
	for _, p := range candidates {
		if !finite(p.LoadSeconds) {
			p.LoadSeconds, p.LoadEvidence = planner.LoadEstimate(p.Model, p.Cards, views, "disk")
		}
		e.Fleet.Candidates = append(e.Fleet.Candidates, p)
	}
	e.Fleet = planner.Canonical(e.Fleet)
	return e
}
