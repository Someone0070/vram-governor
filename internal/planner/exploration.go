package planner

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
)

// ExplorationState retains only an ordering cursor and an unfinished scan of
// structural options. No snapshot, placement, or plan survives a pass. The
// manager owns one state under passMu. Scans use O(candidate count) storage,
// including when the number of disjoint replica partitions is exponential.
type ExplorationState struct {
	signature    string
	cursor       floorOption
	haveCursor   bool
	scan         []int
	scanning     bool
	first, next  floorOption
	count, total int
	evaluated    int
	refresh      bool
	values       []floorMeasurement
	work         map[string]floorWork
}
type floorOption struct {
	indices []int
	rank    float64
}

func (b *PassBudget) UseExplorationState(state *ExplorationState) {
	if b != nil {
		b.exploration = state
	}
}
func floorLess(a, b floorOption) bool {
	if a.rank != b.rank {
		return a.rank < b.rank
	}
	return slices.Compare(a.indices, b.indices) < 0
}

// floorWalker enumerates all nonempty, disjoint replica sets of a queued
// model, up to its job count. Every single target is an option in its own
// right, even if it shares cards with an on-demand instance.
type floorWalker struct {
	s          Snapshot
	candidates []Placement
	counts     map[string]int
	values     []floorMeasurement
	work       map[string]floorWork
}

func (w floorWalker) compatible(prefix []int, i int) bool {
	if len(prefix) == 0 {
		return true
	}
	p := w.candidates[i]
	if p.Model != w.candidates[prefix[0]].Model || len(prefix) >= w.counts[p.Model] {
		return false
	}
	for _, j := range prefix {
		if overlap(p, w.candidates[j]) {
			return false
		}
	}
	return true
}

// advance changes the cursor only at a completed enumeration step. A hard
// ceiling during a long sibling scan retries that step next pass.
func (w floorWalker) advance(at []int) ([]int, bool) {
	next := slices.Clone(at)
	start := 0
	if len(next) > 0 {
		start = next[len(next)-1] + 1
	}
	for {
		for i := start; i < len(w.candidates); i++ {
			if w.s.budget.Check() {
				return at, false
			}
			if w.compatible(next, i) {
				return append(next, i), true
			}
		}
		if len(next) == 0 {
			return nil, true
		}
		start = next[len(next)-1] + 1
		next = next[:len(next)-1]
	}
}

// Ranking measurements are frozen for an interrupted coverage cycle. Live
// speed updates must not reorder the cursor on every pass and starve options.
// Only scalar rates, work totals and setup times survive, never placements.
type floorMeasurement struct {
	decode, prompt, setup float64
	slots                 int
}
type floorWork struct {
	output, prompt, service, keep float64
	runtime                       bool
}

func floorMeasure(s Snapshot, p Placement, count int) floorMeasurement {
	n := min(p.Slots, count)
	v := floorMeasurement{decode: Rate(p, n, false), prompt: Rate(p, n, true), setup: p.LoadSeconds, slots: n}
	if selectedCurrent(s, p) {
		v.setup = p.LoadingSeconds
	}
	if p.Fetch != nil {
		v.setup += p.Fetch.Seconds
	}
	return v
}
func floorCost(values []floorMeasurement, work floorWork) float64 {
	decode, prompt, setup, slots := 0.0, 0.0, 0.0, 0
	for _, v := range values {
		decode += v.decode
		prompt += v.prompt
		setup = math.Max(setup, v.setup)
		slots += v.slots
	}
	if work.runtime {
		return setup + work.service/float64(max(1, slots))
	}
	if work.output > 0 {
		setup += work.output / decode
	}
	if work.prompt > 0 {
		setup += work.prompt / prompt
	}
	return setup
}
func (w floorWalker) rank(indices []int) float64 {
	values := make([]floorMeasurement, 0, len(indices))
	for _, i := range indices {
		values = append(values, w.values[i])
	}
	work := w.work[w.candidates[indices[0]].Model]
	return floorCost(values, work) - work.keep
}
func newFloorWalker(s Snapshot, candidates []Placement, state *ExplorationState) floorWalker {
	candidates = slices.Clone(candidates)
	sort.Slice(candidates, func(i, j int) bool { return placementKey(candidates[i]) < placementKey(candidates[j]) })
	w := floorWalker{s: s, candidates: candidates, counts: map[string]int{}}
	for _, j := range s.Jobs {
		w.counts[j.Model]++
	}
	keys := make([]string, len(candidates))
	for i, p := range candidates {
		keys[i] = placementKey(p)
	}
	// Queue growth above the physical replica bound does not create a new
	// structural option and must not reset an interrupted floor.
	cards := map[string]map[string]bool{}
	for _, p := range candidates {
		if cards[p.Model] == nil {
			cards[p.Model] = map[string]bool{}
		}
		for _, card := range p.Cards {
			cards[p.Model][p.NodeID+"/"+card] = true
		}
	}
	structuralCounts := map[string]int{}
	for model, count := range w.counts {
		structuralCounts[model] = min(count, len(cards[model]))
	}
	data, _ := json.Marshal(struct {
		Keys   []string
		Counts map[string]int
	}{keys, structuralCounts})
	signature := fmt.Sprintf("%x", sha256.Sum256(data))
	if state.signature != signature || state.refresh {
		*state = ExplorationState{signature: signature, values: make([]floorMeasurement, len(candidates)), work: map[string]floorWork{}}
		for _, j := range s.Jobs {
			work := state.work[j.Model]
			work.output += j.OutputTokens
			work.prompt += j.PromptTokens
			work.service += j.ServiceSeconds
			state.work[j.Model] = work
		}
		for i, p := range candidates {
			state.values[i] = floorMeasure(s, p, w.counts[p.Model])
			work := state.work[p.Model]
			work.runtime = p.RuntimeClass != ""
			state.work[p.Model] = work
		}
		base := s.Placements
		if s.incumbent != nil {
			base = planPlacements(*s.incumbent)
		}
		for model, work := range state.work {
			var values []floorMeasurement
			for _, p := range base {
				if p.Model == model {
					values = append(values, floorMeasure(s, p, w.counts[model]))
				}
			}
			if len(values) > 0 {
				work.keep = floorCost(values, work)
				state.work[model] = work
			}
		}
	}
	w.values, w.work = state.values, state.work
	return w
}

// nextFloor finds the next measured rank without retaining the option graph.
// Interrupted scans resume as well as interrupted evaluations. A completed
// scan counts the complete floor and wraps after the previous pass's cursor.
func (w floorWalker) nextFloor(state *ExplorationState) (floorOption, bool) {
	if !state.scanning {
		state.scanning = true
		state.scan = nil
		state.count = 0
		state.first = floorOption{}
		state.next = floorOption{}
	}
	for {
		at, ok := w.advance(state.scan)
		if !ok {
			return floorOption{}, false
		}
		state.scan = at
		if len(at) == 0 {
			break
		}
		option := floorOption{indices: slices.Clone(at), rank: w.rank(at)}
		state.count++
		if len(state.first.indices) == 0 || floorLess(option, state.first) {
			state.first = option
		}
		if (!state.haveCursor || floorLess(state.cursor, option)) && (len(state.next.indices) == 0 || floorLess(option, state.next)) {
			state.next = option
		}
	}
	state.scanning = false
	state.total = state.count
	if len(state.next.indices) > 0 {
		return state.next, true
	}
	return state.first, len(state.first.indices) > 0
}
func floorPlacements(base []Placement, candidates []Placement, option floorOption) []Placement {
	model := candidates[option.indices[0]].Model
	out := make([]Placement, 0, len(base)+len(option.indices))
	for _, p := range base {
		if p.Model != model {
			out = append(out, p)
		}
	}
	for _, i := range option.indices {
		out = append(out, candidates[i])
	}
	return out
}

func samePartition(a, b []Placement) bool {
	if len(a) != len(b) {
		return false
	}
	for _, p := range a {
		if !selectedCurrentChosen(p, b) {
			return false
		}
	}
	return true
}
