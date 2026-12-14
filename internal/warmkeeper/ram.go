package warmkeeper

import (
	"encoding/json"
	"os"
	"sort"
	"time"

	"vram-governor/internal/wsproto"
)

// BudgetParts exposes each measured term of the per-tick RAM budget.
type BudgetParts struct {
	ContainerBudget    int64           `json:"container_budget_bytes"`
	Host               HostBudgetParts `json:"host"`
	MemTotal           int64           `json:"mem_total_bytes"`
	NonCacheWorkingSet int64           `json:"non_cache_working_set_bytes"`
	CurrentPinned      int64           `json:"current_pinned_bytes"`
	ParkedKV           int64           `json:"parked_kv_bytes"`
	SafetyFloor        int64           `json:"safety_floor_bytes"`
	ParkedKVUnknown    bool            `json:"parked_kv_unknown"`
}

// MeasuredBudget saturates at zero; no configured pin limit is involved.
func MeasuredBudget(total, available, pinned, parked, floor int64) (int64, BudgetParts) {
	total = max(0, total)
	available = max(0, min(total, available))
	parts := BudgetParts{MemTotal: total, CurrentPinned: max(0, pinned), ParkedKV: max(0, parked), SafetyFloor: max(floor, total/20)}
	parts.NonCacheWorkingSet = max(0, total-available-parts.CurrentPinned)
	return max(0, total-parts.NonCacheWorkingSet-parts.ParkedKV-parts.SafetyFloor), parts
}

func (k *Keeper) pinnedBytes() int64 {
	var bytes int64
	for _, p := range k.shared {
		bytes += p.bytes
	}
	return bytes
}

func (k *Keeper) readHint() {
	if k.cfg.HintPath == "" {
		return
	}
	data, err := os.ReadFile(k.cfg.HintPath)
	if err != nil {
		return
	}
	var hint wsproto.WarmHintPayload
	if json.Unmarshal(data, &hint) != nil || hint.At.IsZero() || hint.At.After(k.now().Add(time.Minute)) || hint.At.Before(k.hint.At) || hint.ParkedKVBytes < 0 {
		return
	}
	// Normalize even if a sender supplied a different order.
	sort.SliceStable(hint.Ranked, func(i, j int) bool {
		if hint.Ranked[i].Value != hint.Ranked[j].Value {
			return hint.Ranked[i].Value > hint.Ranked[j].Value
		}
		return hint.Ranked[i].Model < hint.Ranked[j].Model
	})
	k.hint = hint
}

func (k *Keeper) hintFresh() bool { return !k.hint.At.IsZero() && k.now().Sub(k.hint.At) < hintMaxAge }
func (k *Keeper) value(id string) float64 {
	if k.hintFresh() {
		for _, p := range k.hint.Ranked {
			if p.Model == id {
				return p.Value
			}
		}
	}
	return 0
}
func (k *Keeper) always(id string) bool {
	for _, a := range k.cfg.Always {
		if a == id {
			return true
		}
	}
	return false
}

// pinOrder ranks by the controller list while it is fresh, then by recency.
func (k *Keeper) pinOrder() []string {
	rank := map[string]int{}
	for i, id := range k.cfg.Always {
		if rank[id] == 0 {
			rank[id] = i + 1
		}
	}
	offset := len(k.cfg.Always)
	if k.hintFresh() {
		if k.hint.Ranked != nil {
			for i, p := range k.hint.Ranked {
				if p.Value > 0 && rank[p.Model] == 0 {
					rank[p.Model] = offset + i + 1
				}
			}
		} else {
			for i, id := range k.hint.Models {
				if rank[id] == 0 {
					rank[id] = offset + i + 1
				}
			}
		}
	}
	order := []*model{}
	for _, m := range k.models {
		// Ranked demand goes first; recently used models still fill whatever
		// budget is left, because RAM left empty helps nobody (a pin dropped
		// when its queue emptied cost a 40 s disk load instead of 7 s).
		if m.present && m.bytes > 0 && (rank[m.ID] > 0 || !m.LastUsed.IsZero()) {
			order = append(order, m)
		}
	}
	sort.Slice(order, func(i, j int) bool {
		a, b := order[i], order[j]
		ri, rj := rank[a.ID], rank[b.ID]
		if (ri > 0) != (rj > 0) {
			return ri > 0
		}
		if ri != rj {
			return ri < rj
		}
		if !a.LastUsed.Equal(b.LastUsed) {
			return a.LastUsed.After(b.LastUsed)
		}
		return a.ID < b.ID
	})
	out := []string{}
	for _, m := range order {
		out = append(out, m.ID)
	}
	return out
}

func (k *Keeper) desired() []string {
	k.readHint()
	var used int64
	seen := map[fileKey]bool{}
	out := []string{}
	for _, id := range k.pinOrder() {
		m := k.models[id]
		extra := int64(0)
		for _, f := range m.files {
			if !seen[f.key()] {
				extra += f.Size
			}
		}
		// Tests and status-only callers may supply byte counts without file facts.
		if len(m.files) == 0 {
			extra = m.bytes
		}
		if !k.always(id) && used+extra > k.budget {
			continue
		}
		used += extra
		for _, f := range m.files {
			seen[f.key()] = true
		}
		out = append(out, id)
	}
	return out
}

func (k *Keeper) releaseOrder() []string {
	rank := map[string]int{}
	for i, id := range k.pinOrder() {
		rank[id] = i + 1
	}
	ids := []string{}
	for id := range k.pins {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		a, b := ids[i], ids[j]
		if k.always(a) != k.always(b) {
			return !k.always(a)
		}
		ra, rb := rank[a], rank[b]
		if (ra == 0) != (rb == 0) {
			return ra == 0
		}
		if ra != rb {
			return ra > rb
		}
		var ua, ub time.Time
		if m := k.models[a]; m != nil {
			ua = m.LastUsed
		}
		if m := k.models[b]; m != nil {
			ub = m.LastUsed
		}
		if !ua.Equal(ub) {
			return ua.Before(ub)
		}
		return a > b
	})
	return ids
}
func (k *Keeper) lowestPriorityPin() string {
	for _, id := range k.releaseOrder() {
		if !k.always(id) {
			return id
		}
	}
	return ""
}

func (k *Keeper) measure(avail int64) error {
	total, err := k.memTotal()
	if err != nil {
		return err
	}
	k.readHint()
	k.budget, k.parts = MeasuredBudget(total, avail, k.pinnedBytes(), k.hint.ParkedKVBytes, k.cfg.FloorBytes)
	k.parts.ContainerBudget = k.budget
	k.parts.Host = k.hostBudget(k.budget, k.pinnedBytes(), k.parts.ParkedKV)
	k.budget = min(k.budget, k.parts.Host.Budget)
	k.parts.ParkedKVUnknown = k.hint.ParkedKVUnknown
	return nil
}
