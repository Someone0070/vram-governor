package workloads

import (
	"fmt"
	"vram-governor/internal/capability"
)

// Preserve distinct measured phases and concurrency points before retaining
// repeated samples of a class. A stream of decode samples must not evict the
// only measured RAM load, making every consolidation cost unknown.
func plannerEvidenceKey(r capability.Record) string {
	if o := r.Load; o != nil {
		return fmt.Sprintf("load/%s/%s/%s/%s/%s", o.TargetID, o.Model, o.Tier, capability.CardKey(o.Cards), o.Config.FlagKey())
	}
	if o := r.Speed; o != nil {
		return fmt.Sprintf("speed/%s/%s/%d/%t/%t", o.TargetID, o.Model, o.Concurrency, o.Curve, o.Learned)
	}
	return r.Kind
}

func retainPlannerEvidence(rows []capability.Record, capacity int) []capability.Record {
	if len(rows) <= capacity {
		return rows
	}
	counts := map[string]int{}
	for _, r := range rows {
		counts[plannerEvidenceKey(r)]++
	}
	for len(rows) > capacity {
		remove := 0
		for i, r := range rows {
			if counts[plannerEvidenceKey(r)] > 1 {
				remove = i
				break
			}
		}
		counts[plannerEvidenceKey(rows[remove])]--
		copy(rows[remove:], rows[remove+1:])
		rows[len(rows)-1] = capability.Record{}
		rows = rows[:len(rows)-1]
	}
	return rows
}
