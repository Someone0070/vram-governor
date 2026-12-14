// Package planner predicts placements and completion timelines without performing I/O.
package planner

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"sort"
	"time"
	"vram-governor/internal/capability"
)

type Card struct {
	ReservedMiB    float64                 `json:"reserved_mib,omitempty"`
	FixedOverhead  capability.Distribution `json:"fixed_overhead"`
	ID             string                  `json:"id"`
	TotalMiB       float64                 `json:"total_mib"`
	FreeMiB        float64                 `json:"free_mib"`
	Holder         string                  `json:"holder,omitempty"`
	Blocked        bool                    `json:"blocked,omitempty"`
	AvailableAfter float64                 `json:"available_after,omitempty"`
}

// CapacityMiB excludes measured allocations the executor cannot reclaim.
func (c Card) CapacityMiB() float64 { return max(0, c.TotalMiB-c.ReservedMiB) }

type Node struct {
	ID    string `json:"id"`
	Cards []Card `json:"cards"`
}
type Job struct {
	PromptSize        capability.Distribution `json:"prompt_size"`
	OutputSize        capability.Distribution `json:"output_size"`
	WorkUnknown       bool                    `json:"work_unknown,omitempty"`
	PromptByPlacement map[string]float64      `json:"prompt_by_placement,omitempty"`
	Service           capability.Distribution `json:"service_distribution"`
	// Runtime jobs use wall time from finished work, rather than token rates.
	EligibleTargets []string  `json:"eligible_targets,omitempty"`
	ServiceSeconds  float64   `json:"service_seconds,omitempty"`
	TargetID        string    `json:"target_id,omitempty"`
	ID              string    `json:"id"`
	Model           string    `json:"model"`
	PromptTokens    float64   `json:"prompt_tokens"`
	OutputTokens    float64   `json:"output_tokens"`
	Context         int       `json:"context"`
	QueuedAt        time.Time `json:"queued_at,omitempty"`
	Priority        int       `json:"priority"`
	Running         bool      `json:"running"`
	PlacementID     string    `json:"placement_id,omitempty"`
}
type Speed struct {
	Concurrency int     `json:"concurrency"`
	DecodeTPS   float64 `json:"decode_tps"`
	PromptTPS   float64 `json:"prompt_tps"`
}
type Placement struct {
	// StartState journals the physical state used by failed-option backoff.
	StartState  string `json:"start_state,omitempty"`
	budget      *PassBudget
	Fetch       *DiskFetch                         `json:"fetch,omitempty"`
	Memory      map[string]capability.Distribution `json:"memory_distributions,omitempty"`
	Config      capability.Config                  `json:"config"`
	Decode      capability.Distribution            `json:"decode_distribution"`
	Prompt      capability.Distribution            `json:"prompt_distribution"`
	Load        capability.Distribution            `json:"load_distribution"`
	Unload      capability.Distribution            `json:"unload_distribution"`
	Park        capability.Distribution            `json:"park_distribution"`
	Resume      capability.Distribution            `json:"resume_distribution"`
	Rates       map[int]RateDistribution           `json:"rate_distributions,omitempty"`
	Exploration bool                               `json:"exploration,omitempty"`

	ControlUnavailable string             `json:"control_unavailable,omitempty"`
	RuntimeClass       string             `json:"runtime_class,omitempty"`
	VRAMMiB            map[string]float64 `json:"vram_mib,omitempty"`
	MemoryEvidence     string             `json:"memory_evidence,omitempty"`
	CurveEvidence      int                `json:"curve_evidence,omitempty"`
	DecodeEvidence     int                `json:"decode_evidence"`
	PromptEvidence     int                `json:"prompt_evidence"`
	SpeedUnknown       bool               `json:"speed_unknown,omitempty"`
	LoadEvidence       string             `json:"load_evidence"`
	ID                 string             `json:"id"`
	NodeID             string             `json:"node_id"`
	Model              string             `json:"model"`
	Cards              []string           `json:"cards"`
	Slots              int                `json:"slots"`
	Context            int                `json:"context"`
	MaxContext         int                `json:"max_context"`
	DecodeTPS          float64            `json:"decode_tps"`
	PromptTPS          float64            `json:"prompt_tps"`
	Efficiency         float64            `json:"efficiency"`
	Curve              []Speed            `json:"curve,omitempty"`
	LoadSeconds        float64            `json:"load_seconds"`
	UnloadSeconds      float64            `json:"unload_seconds"`
	ParkSeconds        float64            `json:"park_seconds"`
	ResumeSeconds      float64            `json:"resume_seconds"`
	LoadingSeconds     float64            `json:"loading_seconds"`
}
type RateDistribution struct {
	Decode capability.Distribution `json:"decode"`
	Prompt capability.Distribution `json:"prompt"`
}
type Objective string

const (
	Throughput Objective = "throughput"
	Latency    Objective = "latency"
)

func (o Objective) Valid() bool { return o == Throughput || o == Latency }
func (o Objective) Effective() Objective {
	if o == Latency {
		return Latency
	}
	return Throughput
}

type CandidateRemoval struct {
	ID     string `json:"id"`
	Model  string `json:"model"`
	Reason string `json:"reason"`
}

type Snapshot struct {
	Removed           []CandidateRemoval `json:"removed,omitempty"`
	replicaCosts      *replicaCostCache
	incumbent         *Plan
	budget            *PassBudget
	Disks             []DiskInventory                    `json:"disks,omitempty"`
	Objective         Objective                          `json:"objective"`
	EvaluationCost    capability.Distribution            `json:"evaluation_cost"`
	QueueChange       capability.Distribution            `json:"queue_change_seconds"`
	PredictionScatter capability.Distribution            `json:"prediction_scatter"`
	ArrivalRates      map[string]capability.Distribution `json:"arrival_rates,omitempty"`

	Nodes      []Node      `json:"nodes"`
	Placements []Placement `json:"placements"`
	Candidates []Placement `json:"candidates"`
	Jobs       []Job       `json:"jobs"`
}
type Assignment struct {
	JobID       string  `json:"job_id"`
	PlacementID string  `json:"placement_id"`
	Start       float64 `json:"start"`
	Finish      float64 `json:"finish"`
}
type Action struct {
	FailedOption      *Placement `json:"failed_option,omitempty"`
	NodeID            string     `json:"node_id,omitempty"`
	Path              string     `json:"path,omitempty"`
	Fetch             *DiskFetch `json:"fetch,omitempty"`
	CurveEvidence     int        `json:"curve_evidence,omitempty"`
	DecodeEvidence    int        `json:"decode_evidence"`
	PromptEvidence    int        `json:"prompt_evidence"`
	LoadEvidence      string     `json:"load_evidence"`
	PredictionUnknown bool       `json:"prediction_unknown,omitempty"`
	Kind              string     `json:"kind"`
	Model             string     `json:"model"`
	From              string     `json:"from,omitempty"`
	To                string     `json:"to,omitempty"`
	Start             float64    `json:"start"`
	Finish            float64    `json:"finish"`
	Reason            string     `json:"reason"`
}
type Hold struct {
	Placement Placement `json:"placement"`
	Start     float64   `json:"start"`
	Finish    float64   `json:"finish"`
}
type Plan struct {
	NoSearchReason       string             `json:"no_search_reason,omitempty"`
	FloorComplete        bool               `json:"floor_complete"`
	FloorCovered         int                `json:"floor_covered"`
	FloorOptions         int                `json:"floor_options"`
	BestAlternativeGain  float64            `json:"best_alternative_gain"`
	AlternativeEvaluated bool               `json:"alternative_evaluated"`
	BudgetStop           string             `json:"budget_stop,omitempty"`
	Objective            Objective          `json:"objective"`
	ExpectedCost         float64            `json:"expected_cost"`
	CostSpread           float64            `json:"cost_spread"`
	ExpectedGain         float64            `json:"expected_gain"`
	ExpectedLoss         float64            `json:"expected_loss"`
	ExplorationValue     float64            `json:"exploration_value"`
	MeanFirstToken       float64            `json:"mean_first_token"`
	P90FirstToken        float64            `json:"p90_first_token"`
	P90Completion        float64            `json:"p90_completion"`
	FirstTokens          map[string]float64 `json:"first_tokens,omitempty"`

	PredictionUnknown bool         `json:"prediction_unknown,omitempty"`
	Holds             []Hold       `json:"holds"`
	Assignments       []Assignment `json:"assignments"`
	Actions           []Action     `json:"actions"`
	Unplaced          []string     `json:"unplaced"`
	Makespan          float64      `json:"makespan"`
	MeanCompletion    float64      `json:"mean_completion"`
	Evaluations       int          `json:"evaluations"`
}

// Canonical copies caller-owned slices before imposing stable search order.
func Canonical(s Snapshot) Snapshot {
	out := cloneSnapshot(s)
	sort.Slice(out.Disks, func(i, j int) bool { return out.Disks[i].NodeID < out.Disks[j].NodeID })
	for i := range out.Disks {
		d := &out.Disks[i]
		sort.Slice(d.Copies, func(i, j int) bool {
			a, b := d.Copies[i].Fetch, d.Copies[j].Fetch
			return a.Directory+"/"+a.Name < b.Directory+"/"+b.Name
		})
		sort.Slice(d.Files, func(i, j int) bool { return d.Files[i].Path < d.Files[j].Path })
		sort.Slice(d.Directories, func(i, j int) bool { return d.Directories[i].Path < d.Directories[j].Path })
		sort.Slice(d.Sources, func(i, j int) bool { return d.Sources[i].ID < d.Sources[j].ID })
		for k := range d.Sources {
			f := d.Sources[k].Files
			sort.Slice(f, func(i, j int) bool { return f[i].Path < f[j].Path })
		}
	}
	for i := range out.Nodes {
		sort.Slice(out.Nodes[i].Cards, func(a, b int) bool { return out.Nodes[i].Cards[a].ID < out.Nodes[i].Cards[b].ID })
	}
	sort.Slice(out.Nodes, func(i, j int) bool { return out.Nodes[i].ID < out.Nodes[j].ID })
	for _, ps := range [][]Placement{out.Placements, out.Candidates} {
		for i := range ps {
			sort.Slice(ps[i].Curve, func(a, b int) bool { return ps[i].Curve[a].Concurrency < ps[i].Curve[b].Concurrency })
		}
		sort.Slice(ps, func(i, j int) bool { return placementKey(ps[i]) < placementKey(ps[j]) })
	}
	sort.Slice(out.Jobs, func(i, j int) bool {
		a, b := out.Jobs[i], out.Jobs[j]
		if a.Running != b.Running {
			return a.Running
		}
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		return a.ID < b.ID
	})
	return out
}
func Digest(s Snapshot) string {
	s.ArrivalRates = nil
	s.EvaluationCost = capability.Distribution{}
	s.QueueChange = capability.Distribution{}
	b, _ := json.Marshal(Canonical(s))
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func placementKey(p Placement) string {
	b, _ := json.Marshal(struct {
		Model, Node, ID     string
		Cards               []string
		Slots, Context, Max int
	}{p.Model, p.NodeID, p.ID, p.Cards, p.Slots, p.Context, p.MaxContext})
	return string(b)
}
func Same(a, b Placement) bool {
	return a.Model == b.Model && a.NodeID == b.NodeID && a.ID == b.ID && a.Slots == b.Slots && a.Context == b.Context && a.MaxContext == b.MaxContext && slices.Equal(a.Cards, b.Cards)
}

// cloneSnapshot copies mutable storage directly. JSON round trips used to
// allocate strings, maps and reflection state for every search evaluation.
func cloneSnapshot(s Snapshot) Snapshot {
	s.Removed = slices.Clone(s.Removed)
	s.Nodes = slices.Clone(s.Nodes)
	for i := range s.Nodes {
		s.Nodes[i].Cards = slices.Clone(s.Nodes[i].Cards)
	}
	clonePlacements := func(ps []Placement) []Placement {
		ps = slices.Clone(ps)
		for i := range ps {
			p := &ps[i]
			p.Cards = slices.Clone(p.Cards)
			p.Curve = slices.Clone(p.Curve)
			p.Memory = maps.Clone(p.Memory)
			p.Rates = maps.Clone(p.Rates)
			p.VRAMMiB = maps.Clone(p.VRAMMiB)
			p.Config.Flags = maps.Clone(p.Config.Flags)
			p.Config.Devices = slices.Clone(p.Config.Devices)
			if p.Fetch != nil {
				f := *p.Fetch
				p.Fetch = &f
			}
		}
		return ps
	}
	s.Placements = clonePlacements(s.Placements)
	s.Candidates = clonePlacements(s.Candidates)
	s.Jobs = slices.Clone(s.Jobs)
	for i := range s.Jobs {
		s.Jobs[i].PromptByPlacement = maps.Clone(s.Jobs[i].PromptByPlacement)
		s.Jobs[i].EligibleTargets = slices.Clone(s.Jobs[i].EligibleTargets)
	}
	s.ArrivalRates = maps.Clone(s.ArrivalRates)
	s.Disks = slices.Clone(s.Disks)
	for i := range s.Disks {
		d := &s.Disks[i]
		d.Files = slices.Clone(d.Files)
		d.Directories = slices.Clone(d.Directories)
		d.Copies = slices.Clone(d.Copies)
		d.Sources = slices.Clone(d.Sources)
		for j := range d.Sources {
			d.Sources[j].Files = slices.Clone(d.Sources[j].Files)
		}
	}
	return s
}
