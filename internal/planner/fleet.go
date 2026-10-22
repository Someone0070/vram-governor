package planner

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
	"vram-governor/internal/capability"
)

// CapabilityView matches the content-free capability admin export. Fits only
// extrapolate context and slots on measured card sets and runtime flags.
type CapabilityView struct {
	Transferred   bool                         `json:"transferred,omitempty"`
	Loads         []capability.LoadObservation `json:"load_samples,omitempty"`
	Nodes         []Node                       `json:"nodes,omitempty"`
	Targets       []Placement                  `json:"targets,omitempty"`
	Model         string                       `json:"model"`
	Identity      capability.Identity          `json:"identity"`
	Cards         []string                     `json:"cards"`
	Config        capability.Config            `json:"config"`
	Fit           capability.Model             `json:"fit"`
	LoadTime      map[string]float64           `json:"load_time_by_tier"`
	SpeedCurve    []capability.SpeedPoint      `json:"speed_curve"`
	CombinedCurve []capability.SpeedPoint      `json:"combined_speed_curve,omitempty"`
}

func Views(records []capability.Record) []CapabilityView {
	groups := map[string][]capability.LoadObservation{}
	var speeds []capability.SpeedObservation
	for _, r := range records {
		if r.Load != nil {
			o := *r.Load
			k := o.Model + o.Identity.Key() + capability.CardKey(o.Cards) + o.Config.FlagKey()
			groups[k] = append(groups[k], o)
		}
		if r.Speed != nil {
			speeds = append(speeds, *r.Speed)
		}
	}
	keys := []string{}
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := []CapabilityView{}
	for _, k := range keys {
		rows := groups[k]
		o := rows[len(rows)-1]
		targets := map[string]bool{}
		for _, r := range rows {
			targets[r.TargetID] = true
		}
		var related []capability.SpeedObservation
		for _, r := range speeds {
			if r.Model == o.Model && targets[r.TargetID] {
				related = append(related, r)
			}
		}
		out = append(out, CapabilityView{Model: o.Model, Identity: o.Identity, Cards: o.Cards, Config: o.Config, Loads: rows, Fit: capability.Fit(rows, o.Identity, o.Cards, o.Config), LoadTime: capability.LoadTimes(rows), SpeedCurve: capability.SpeedCurve(related), CombinedCurve: CombinedCurve(related)})
	}
	return out
}

// Candidates generates relevant context/slot choices from measured memory fits
// and advertised targets. Transferred single-card fits need measured bandwidth.
func Candidates(nodes []Node, views []CapabilityView, jobs []Job, warm map[string]bool) []Placement {
	return CandidatesUntil(nodes, views, jobs, warm, time.Time{})
}

// CandidatesUntil shares the measured queue-stability window with search.
func CandidatesUntil(nodes []Node, views []CapabilityView, jobs []Job, warm map[string]bool, deadline time.Time) []Placement {
	return candidatesWithin(nodes, views, jobs, warm, deadline, nil)
}
func CandidatesWithin(nodes []Node, views []CapabilityView, jobs []Job, warm map[string]bool, b *PassBudget) []Placement {
	return candidatesWithin(nodes, views, jobs, warm, b.Deadline(), b)
}
func candidatesWithin(nodes []Node, views []CapabilityView, jobs []Job, warm map[string]bool, deadline time.Time, b *PassBudget) []Placement {
	out := []Placement{}
	originalViews := views
	views = expandCardViewsUntil(nodes, views, deadline)
	for vi, v := range views {
		if b.Check() || (!deadline.IsZero() && time.Now().After(deadline)) {
			break
		}
		node := ""
		free := map[string]float64{}
		for _, n := range nodes {
			cards := map[string]Card{}
			for _, c := range n.Cards {
				cards[c.ID] = c
			}
			ok := len(v.Cards) > 0
			for _, id := range v.Cards {
				c, exists := cards[id]
				ok = ok && exists && !c.Blocked
				free[id] = c.CapacityMiB()
			}
			if ok {
				node = n.ID
				break
			}
		}
		if node == "" {
			continue
		}
		required, count := 1, 0
		var requestContexts []int
		for _, j := range jobs {
			if j.Model == v.Model {
				required = max(required, j.Context, int(math.Ceil(j.PromptTokens+j.OutputTokens)))
				count++
				requestContexts = append(requestContexts, max(j.Context, int(math.Ceil(j.PromptTokens+j.OutputTokens))))
			}
		}
		if count == 0 {
			continue
		}
		decode, prompt := 0.0, 0.0
		var curve []Speed
		efficiency := 0.0
		for _, sp := range v.SpeedCurve {
			if sp.Concurrency == 1 {
				decode, prompt = sp.DecodeTPS, sp.PromptTPS
			}
			curve = append(curve, Speed{sp.Concurrency, sp.DecodeTPS * float64(sp.Concurrency), sp.PromptTPS * float64(sp.Concurrency)})
		}
		for _, sp := range v.CombinedCurve {
			found := false
			for i := range curve {
				if curve[i].Concurrency == sp.Concurrency {
					curve[i].DecodeTPS = sp.DecodeTPS
					found = true
				}
			}
			if !found {
				curve = append(curve, Speed{Concurrency: sp.Concurrency, DecodeTPS: sp.DecodeTPS})
			}
		}
		sort.Slice(curve, func(i, j int) bool { return curve[i].Concurrency < curve[j].Concurrency })
		for _, sp := range curve {
			if sp.Concurrency > 1 && sp.DecodeTPS > 0 && decode > 0 {
				efficiency = sp.DecodeTPS / (decode * float64(sp.Concurrency))
				break
			}
		}
		tier := "disk"
		if warm[node+"/"+v.Model] {
			tier = "ram"
		}
		sort.Sort(sort.Reverse(sort.IntSlice(requestContexts)))
		pools := make([]int, count+1)
		for i, size := range requestContexts {
			pools[i+1] = pools[i] + size
		}
		lo, hi := 0, count
		for lo < hi {
			mid := lo + (hi-lo+1)/2
			c := v.Config
			c.Slots = mid
			c.Context = pools[mid]
			if v.Fit.Fits(c, free, 0).Fits {
				lo = mid
			} else {
				hi = mid - 1
			}
		}
		// Keep observed shapes independently of the largest queue-sized pool.
		// A failed extrapolated pool is not evidence against a measured shape.
		slotSet := map[int]bool{1: true, lo: true, v.Config.Slots: true}
		for _, o := range v.Loads {
			if o.Outcome == "loaded" {
				slotSet[o.Config.Slots] = true
			}
		}
		for _, sp := range v.SpeedCurve {
			if sp.Concurrency > 0 {
				slotSet[sp.Concurrency] = true
			}
		}
		for _, sp := range v.CombinedCurve {
			if sp.Concurrency > 0 {
				slotSet[sp.Concurrency] = true
			}
		}
		slotChoices := []int{}
		for n := range slotSet {
			if n > 0 {
				slotChoices = append(slotChoices, n)
			}
		}
		sort.Ints(slotChoices)
		for _, slots := range slotChoices {
			if !deadline.IsZero() && time.Now().After(deadline) {
				break
			}
			contexts := []int{pools[min(slots, count)], v.Config.Context}
			for _, o := range v.Loads {
				if o.Outcome == "loaded" && o.Config.Slots == slots {
					contexts = append(contexts, o.Config.Context)
				}
			}
			sort.Ints(contexts)
			for ci, context := range contexts {
				if context < required || (ci > 0 && context == contexts[ci-1]) {
					continue
				}
				c := v.Config
				c.Slots, c.Context = slots, context
				prediction := v.Fit.Fits(c, free, 0)
				if !prediction.Fits {
					continue
				}
				memory := map[string]capability.Distribution{}
				for id, device := range prediction.Devices {
					memory[id] = device.Distribution
				}
				p := Placement{Memory: memory, ID: fmt.Sprintf("%s-instance-%s-%d-%d-%d", node, v.Model, vi, slots, context), NodeID: node, Model: v.Model, Cards: append([]string(nil), v.Cards...), Slots: slots, Context: context, MaxContext: required, Config: c, DecodeTPS: decode, PromptTPS: prompt, Efficiency: efficiency, Curve: curve, CurveEvidence: 2, DecodeEvidence: 2, PromptEvidence: 2}
				if v.Transferred {
					p.DecodeEvidence, p.PromptEvidence = 4, 4
					p.Decode = speedDistribution(v, false)
					p.Prompt = speedDistribution(v, true)
					p.Exploration = true
				}
				p = ResolveEstimates(p, originalViews, tier)
				if positive(p.DecodeTPS) && p.LoadSeconds > 0 {
					out = append(out, p)
				}
			}
		}
	}
	for _, v := range originalViews {
		for _, p := range v.Targets {
			tier := "disk"
			if warm[p.NodeID+"/"+p.Model] {
				tier = "ram"
			}
			p = ResolveEstimates(p, originalViews, tier)
			if positive(p.DecodeTPS) && p.LoadSeconds > 0 {
				out = append(out, p)
			}
		}
	}

	return out
}

// ExportNodes merges exported inventory and target card identities with memory
// observations. Older exports use their observed working envelope for capacity.
func ExportNodes(views []CapabilityView) []Node {
	nodes := map[string]map[string]Card{}
	for _, v := range views {
		for _, n := range v.Nodes {
			if nodes[n.ID] == nil {
				nodes[n.ID] = map[string]Card{}
			}
			for _, c := range n.Cards {
				nodes[n.ID][c.ID] = c
			}
		}
	}
	for _, v := range views {
		cards := append([]string(nil), v.Cards...)
		for _, p := range v.Targets {
			cards = append(cards, p.Cards...)
		}
		for _, id := range cards {
			i := strings.LastIndex(id, "-gpu")
			if i < 1 {
				continue
			}
			node := id[:i]
			if nodes[node] == nil {
				nodes[node] = map[string]Card{}
			}
			b := v.Fit.Devices[id]
			total := b.Fixed + b.PerToken*float64(v.Config.Context) + b.PerSlot*float64(v.Config.Slots)
			c := nodes[node][id]
			c.ID = id
			c.TotalMiB = max(c.TotalMiB, total)
			c.FreeMiB = c.TotalMiB
			nodes[node][id] = c
		}
	}
	out := []Node{}
	for id, cards := range nodes {
		n := Node{ID: id}
		for _, c := range cards {
			n.Cards = append(n.Cards, c)
		}
		out = append(out, n)
	}
	return Canonical(Snapshot{Nodes: out}).Nodes
}

// CombinedCurve preserves aggregate decode samples separately from the
// per-job finished-request speeds in capability.SpeedCurve.
func CombinedCurve(rows []capability.SpeedObservation) []capability.SpeedPoint {
	type key struct {
		model, target string
		n             int
	}
	by := map[key]capability.SpeedPoint{}
	for _, r := range rows {
		if !r.Curve || r.Concurrency < 1 || r.DecodeTPS <= 0 {
			continue
		}
		k := key{r.Model, r.TargetID, r.Concurrency}
		v := by[k]
		v.Model = r.Model
		v.TargetID = r.TargetID
		v.Concurrency = r.Concurrency
		v.DecodeTPS += r.DecodeTPS
		v.Count++
		by[k] = v
	}
	out := []capability.SpeedPoint{}
	for _, v := range by {
		if v.Count > 0 {
			var values []float64
			for _, r := range rows {
				if r.Curve && r.Model == v.Model && r.TargetID == v.TargetID && r.Concurrency == v.Concurrency && r.DecodeTPS > 0 {
					values = append(values, r.DecodeTPS)
				}
			}
			v.Decode = capability.Measure(values)
			v.DecodeTPS /= float64(v.Count)
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Model != b.Model {
			return a.Model < b.Model
		}
		if a.TargetID != b.TargetID {
			return a.TargetID < b.TargetID
		}
		return a.Concurrency < b.Concurrency
	})
	return out
}
