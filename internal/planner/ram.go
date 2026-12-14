package planner

import (
	"math"
	"sort"
	"time"

	"vram-governor/internal/capability"
)

// RAMUse is a content-free history sample. Arrival drives the rate;
// UsedAt drives the horizon. NodeID attributes observed traffic.
type RAMUse struct {
	Model, NodeID   string
	Arrival, UsedAt time.Time
	Work            float64
}

// RAMPin is expected saved loading time weighted by work served.
// Work is prompt plus output tokens (one unit if counts are unknown).
type RAMPin struct {
	Model          string  `json:"model"`
	Value          float64 `json:"value"`
	Bytes          int64   `json:"bytes"`
	Probability    float64 `json:"probability"`
	HorizonSeconds float64 `json:"horizon_seconds"`
	ArrivalRate    float64 `json:"arrival_rate_per_second"`
	Work           float64 `json:"work"`
	SavedSeconds   float64 `json:"saved_seconds"`
	EstimatedLoad  bool    `json:"estimated_load"`
}

// RankRAM is pure. A Poisson model uses exponentially decayed arrivals,
// normalized over the observation window. Unassigned work is apportioned
// across eligible nodes. The horizon is the median positive gap between
// consecutive uses; unobserved gaps use the measured observation exposure.
func RankRAM(now, since time.Time, snapshot Snapshot, plan Plan, views []CapabilityView, history []RAMUse, sizes map[string]map[string]int64) map[string][]RAMPin {
	placements := map[string]Placement{}
	eligible := map[string]map[string]bool{}
	candidates := append(append([]Placement{}, snapshot.Candidates...), snapshot.Placements...)
	for _, h := range plan.Holds {
		candidates = append(candidates, h.Placement)
	}
	for _, p := range candidates {
		placements[p.ID+"\x00"+p.Model] = p
		if p.NodeID == "" || p.Model == "" {
			continue
		}
		if eligible[p.Model] == nil {
			eligible[p.Model] = map[string]bool{}
		}
		eligible[p.Model][p.NodeID] = true
	}
	assigned := map[string]Assignment{}
	for _, a := range plan.Assignments {
		assigned[a.JobID] = a
	}
	horizon := map[string]float64{}
	byModel := map[string][]RAMUse{}
	for _, u := range history {
		if !u.Arrival.Before(since) && !u.Arrival.After(now) {
			byModel[u.Model] = append(byModel[u.Model], u)
		}
	}
	for model, uses := range byModel {
		times := []time.Time{}
		for _, u := range uses {
			if !u.UsedAt.IsZero() && !u.UsedAt.After(now) {
				times = append(times, u.UsedAt)
			}
		}
		sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
		gaps := []float64{}
		for i := 1; i < len(times); i++ {
			if d := times[i].Sub(times[i-1]).Seconds(); d > 0 {
				gaps = append(gaps, d)
			}
		}
		sort.Float64s(gaps)
		if n := len(gaps); n > 0 {
			h := gaps[n/2]
			if n%2 == 0 {
				h = (h + gaps[n/2-1]) / 2
			}
			horizon[model] = h
		}
	}
	out := map[string][]RAMPin{}
	for model, nodes := range eligible {
		h := horizon[model]
		if h <= 0 {
			var gaps []float64
			for _, observed := range horizon {
				if observed > 0 {
					gaps = append(gaps, observed)
				}
			}
			h = median(gaps)
			if h <= 0 {
				h = math.Max(0, now.Sub(since).Seconds())
			}
			if h <= 0 {
				continue
			}
		}
		tau := h / math.Ln2
		exposure := tau * -math.Expm1(-math.Max(0, now.Sub(since).Seconds())/tau)
		totalWeight, totalWork := 0.0, 0.0
		nodeWeight := map[string]float64{}
		for _, u := range byModel[model] {
			weight := math.Exp(-now.Sub(u.Arrival).Seconds() / tau)
			totalWeight += weight
			totalWork += weight * math.Max(1, u.Work)
			nodeWeight[u.NodeID] += weight
		}
		meanWork := 1.0
		if totalWeight > 0 {
			meanWork = totalWork / totalWeight
		}
		for node := range nodes {
			share := 1 / float64(len(nodes))
			observed := 0.0
			for n, w := range nodeWeight {
				if nodes[n] {
					observed += w
				}
			}
			if observed > 0 {
				share = nodeWeight[node] / observed
			}
			rate := totalWeight / exposure * share
			expected := rate * h
			probability := -math.Expm1(-expected)
			work := expected * meanWork
			for _, j := range snapshot.Jobs {
				if j.Model != model {
					continue
				}
				a, planned := assigned[j.ID]
				pid := j.PlacementID
				if planned {
					pid = a.PlacementID
				}
				p, known := placements[pid+"\x00"+model]
				if known {
					if p.NodeID == node && (j.Running || !planned || a.Start <= h) {
						probability = 1
						work += math.Max(1, j.PromptTokens+j.OutputTokens)
					}
				} else {
					probability = 1 - (1-probability)*(1-share)
					work += share * math.Max(1, j.PromptTokens+j.OutputTokens)
				}
			}
			for _, hold := range plan.Holds {
				if hold.Placement.Model == model && hold.Placement.NodeID == node && hold.Start <= h {
					probability = 1
					work = math.Max(work, 1)
				}
			}
			best := RAMPin{Model: model, Probability: probability, HorizonSeconds: h, ArrivalRate: rate, Work: work, EstimatedLoad: true}
			for _, p := range candidates {
				if p.NodeID != node || p.Model != model {
					continue
				}
				bytes := sizes[node][model]
				disk, ram := 0.0, 0.0
				for _, v := range views {
					if v.Model != model || capability.CardKey(v.Cards) != capability.CardKey(p.Cards) {
						continue
					}
					n := v.Identity.GGUF.Size
					if v.Identity.MMProj != nil {
						n += v.Identity.MMProj.Size
					}
					bytes = max(bytes, n)
					disk = math.Max(disk, v.LoadTime["disk"])
					ram = math.Max(ram, v.LoadTime["ram"])
				}
				estimated := disk <= 0 || ram <= 0
				if disk <= 0 {
					disk, _ = LoadEstimate(model, p.Cards, views, "disk")
				}
				if ram <= 0 {
					ram, _ = LoadEstimate(model, p.Cards, views, "ram")
				}
				if disk <= 0 || ram <= 0 {
					continue
				}
				saving := math.Max(0, disk-ram)
				if saving > best.SavedSeconds {
					best.Bytes = bytes
					best.SavedSeconds = saving
					best.EstimatedLoad = estimated
				}
			}
			best.Value = best.Probability * best.SavedSeconds * best.Work
			out[node] = append(out[node], best)
		}
	}
	for node := range out {
		sort.Slice(out[node], func(i, j int) bool {
			a, b := out[node][i], out[node][j]
			if a.Value != b.Value {
				return a.Value > b.Value
			}
			return a.Model < b.Model
		})
	}
	return out
}
