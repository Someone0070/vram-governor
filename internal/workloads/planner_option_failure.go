package workloads

import (
	"fmt"
	"sort"
	"strings"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

// Option exclusions use namespaced failure keys in the existing durable
// runtime map. The action history API is bounded, so it cannot be the sole
// authority for restart backoff. No schema or out-of-scope store edit is needed.
const plannerOptionFailurePrefix = "option:"

func (m *Manager) restorePlannerFailureMarkersLocked() {
	for key, count := range m.planner.failures {
		if count > 0 && strings.HasPrefix(key, plannerOptionFailurePrefix) {
			if m.planner.unusable == nil {
				m.planner.unusable = map[string]string{}
			}
			m.planner.unusable[strings.TrimPrefix(key, plannerOptionFailurePrefix)] = "durable failed option; awaiting changed physical node state"
		}
	}
}

// An option is a physical shape, not its enumeration index. Reordering views
// must not turn a failed option into a fresh candidate.
func plannerOptionKey(p planner.Placement) string {
	return plannerFactDigest(struct {
		Model, Node, Cards, Flags, Split string
		Slots, Context                   int
	}{p.Model, p.NodeID, plannerCardKey(p.Cards), p.Config.FlagKey(), p.Config.TensorSplit, p.Slots, p.Context})
}
func plannerCardKey(cards []string) string {
	copy := append([]string(nil), cards...)
	sort.Strings(copy)
	return fmt.Sprint(copy)
}

// Queue counters, job completions, telemetry timestamps and transient free VRAM
// do not clear a start failure. A changed allocation, card inventory, model file
// identity or gateway/control availability does. Returning to a failed state
// remains blocked; a polling pass never consumes the exclusion.
func plannerOptionState(s planner.Snapshot, p planner.Placement) string {
	facts := []string{}
	for _, n := range s.Nodes {
		if n.ID != p.NodeID {
			continue
		}
		for _, c := range n.Cards {
			if containsString(p.Cards, c.ID) {
				facts = append(facts, fmt.Sprintf("card:%s:%g", c.ID, c.TotalMiB))
			}
		}
	}
	for _, old := range s.Placements {
		// Our own pending/failed start and its cleanup are not new capacity
		// evidence. Their generated IDs must never unlock another attempt.
		if strings.HasPrefix(old.ID, p.NodeID+"-inst-") && old.Model == p.Model && old.Slots == p.Slots && old.Context == p.Context && cardsEqual(old.Cards, p.Cards) {
			continue
		}
		if old.NodeID == p.NodeID && cardsOverlap(old.Cards, p.Cards) {
			facts = append(facts, "resident:"+old.ID+":"+plannerOptionKey(old))
		}
	}
	for _, d := range s.Disks {
		if d.NodeID != p.NodeID {
			continue
		}
		facts = append(facts, fmt.Sprintf("control:%t:%t", d.InstanceGateway, d.ControlError != ""))
		for _, f := range d.Files {
			if f.Model == p.Model {
				facts = append(facts, fmt.Sprintf("file:%s:%v", f.Path, f.Identity))
			}
		}
	}
	sort.Strings(facts)
	return plannerFactDigest(facts)
}

// Caller holds planner.mu. The original load step retains its fingerprint in
// both completed and rollback journals, so restart restores the same exclusion.
func (m *Manager) rememberPlannerFailureLocked(a store.PlannerAction) {
	if a.Error == "" || a.Error == "planner switched to shadow" || plannerDrainTimeout(a) {
		return
	}
	model, id := a.FailureModel, a.FailedPlacement
	if model == "" {
		model, id = a.Action.Model, a.Action.To
	}
	steps := a.Steps
	if a.Action.FailedOption != nil {
		steps = []store.PlannerStep{{Placement: *a.Action.FailedOption}}
	}
	for _, step := range steps {
		p := step.Placement
		if p.Model != model || p.ID != id {
			continue
		}
		if m.planner.unusable == nil {
			m.planner.unusable = map[string]string{}
		}
		key := plannerOptionKey(p) + "/" + p.StartState
		m.planner.unusable[key] = a.Error
		if m.planner.failures == nil {
			m.planner.failures = map[string]int{}
		}
		m.planner.failures[plannerOptionFailurePrefix+key] = 1
	}
}

// Older controllers mistook a healthy source drain for a destination start
// failure. The step journal disambiguates this exact executor error from real
// command failures. Explicit stream stalls retain the usual option backoff.
func plannerDrainTimeout(a store.PlannerAction) bool {
	if a.State != "abandoned" || a.Next < 0 || a.Next >= len(a.Steps) || strings.Contains(a.Error, "; source stream stalled") {
		return false
	}
	step := a.Steps[a.Next]
	if step.Kind != "unload" && step.Kind != "park" {
		return false
	}
	prefix := fmt.Sprintf("executor made no progress within measured bound at step %d (%s %s on %s)", a.Next, step.Kind, step.Placement.Model, step.Placement.ID)
	return a.Error == prefix || strings.HasPrefix(a.Error, prefix+"; ")
}

func (m *Manager) clearPlannerDrainFailureLocked(a store.PlannerAction) {
	if !plannerDrainTimeout(a) {
		return
	}
	for _, step := range a.Steps {
		p := step.Placement
		if a.Action.FailedOption != nil {
			p = *a.Action.FailedOption
		} else if p.ID != a.FailedPlacement && p.ID != a.Action.To {
			continue
		}
		key := plannerOptionKey(p) + "/" + p.StartState
		delete(m.planner.unusable, key)
		delete(m.planner.failures, plannerOptionFailurePrefix+key)
	}
}
