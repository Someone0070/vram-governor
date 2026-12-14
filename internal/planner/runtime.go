package planner

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// drainRuntime reserves a worker slot for each non-preemptible job. Service
// estimates are measured wall times, so concurrency does not multiply a rate.
func drainRuntime(p Placement, jobs []Job, start float64, limit int) ([]Assignment, float64) {
	slots := make([]float64, min(p.Slots, limit))
	if len(slots) == 0 {
		return nil, math.Inf(1)
	}
	for i := range slots {
		slots[i] = start
	}
	var out []Assignment
	finish := start
	for _, j := range jobs {
		if !positive(j.ServiceSeconds) {
			return nil, math.Inf(1)
		}
		sort.Float64s(slots)
		end := slots[0] + j.ServiceSeconds
		out = append(out, Assignment{j.ID, p.ID, slots[0], end})
		slots[0] = end
		finish = math.Max(finish, end)
	}
	return out, finish
}

func runtimeRunning(s Snapshot, p Placement) bool {
	if p.RuntimeClass == "" {
		return false
	}
	for _, j := range s.Jobs {
		if p.RuntimeClass == "speech" && j.Running {
			for _, other := range s.Placements {
				if other.RuntimeClass == "speech" && other.NodeID == p.NodeID && other.ID == j.PlacementID {
					return true
				}
			}
		}
		if j.Running && j.PlacementID == p.ID {
			return true
		}
	}
	return false
}

func stopKind(p Placement) string {
	if p.RuntimeClass != "" {
		return "runtime-stop"
	}
	return "unload"
}

func explainRuntimeActions(s Snapshot, baseline Plan, plan *Plan) {
	for i := range plan.Actions {
		a := &plan.Actions[i]
		if a.Kind != "runtime-stop" {
			continue
		}
		for _, old := range s.Placements {
			if old.ID != a.From || old.Model != a.Model {
				continue
			}
			queue := 0
			for _, j := range s.Jobs {
				if j.Model == old.Model && !j.Running {
					queue++
				}
			}
			for _, h := range plan.Holds {
				if h.Placement.RuntimeClass != "" || !overlap(old, h.Placement) {
					continue
				}
				count := 0
				for _, j := range s.Jobs {
					if j.Model == h.Placement.Model && !j.Running {
						count++
					}
				}
				memory := 0.0
				for _, v := range old.VRAMMiB {
					memory += v
				}
				queueReason := fmt.Sprintf("%s has %d queued jobs retained in plan", old.RuntimeClass, queue)
				if queue == 0 {
					queueReason = old.RuntimeClass + " queue empty"
				}
				a.Reason = fmt.Sprintf("stop %s on %s: frees %.1f GiB for %s, %d queued jobs drain %.1f s sooner; %s; stop costs %.1f s", old.RuntimeClass, strings.Join(old.Cards, ","), memory/1024, h.Placement.Model, count, math.Max(0, modelFinish(s, baseline, h.Placement.Model)-modelFinish(s, *plan, h.Placement.Model)), queueReason, a.Finish-a.Start)
				break
			}
		}
	}
}
