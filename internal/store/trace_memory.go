package store

import (
	"sort"
	"time"

	"vram-governor/internal/domain"
)

// Development reporting keeps the same bounded seek semantics as PostgreSQL.
// Index entries contain only IDs and times; bodies are cloned after selection.
type memoryReporting struct {
	terminal        []TraceCursor
	active          map[string]bool
	cards           map[string][]TraceCursor
	cardsByWorkload map[string][]string
	loads           []TraceCursor
}

func cursorLess(a, b TraceCursor) bool {
	if a.FinishedAt.Equal(b.FinishedAt) {
		return a.ID < b.ID
	}
	return a.FinishedAt.Before(b.FinishedAt)
}
func replaceReportCursor(index []TraceCursor, old, next *TraceCursor) []TraceCursor {
	if old != nil {
		pos := sort.Search(len(index), func(i int) bool { return !cursorLess(index[i], *old) })
		if pos < len(index) && index[pos] == *old {
			index = append(index[:pos], index[pos+1:]...)
		}
	}
	if next != nil {
		pos := sort.Search(len(index), func(i int) bool { return !cursorLess(index[i], *next) })
		index = append(index, TraceCursor{})
		copy(index[pos+1:], index[pos:])
		index[pos] = *next
	}
	return index
}
func workloadCursor(w *domain.Workload) *TraceCursor {
	if w == nil || w.FinishedAt == nil || !terminalWorkloadStatus(w.Status) {
		return nil
	}
	return &TraceCursor{*w.FinishedAt, w.Request.ID}
}
func (m *MemoryStore) indexTraceWorkloadLocked(old, next *domain.Workload) {
	r := &m.reporting
	if r.active == nil {
		r.active = map[string]bool{}
		r.cards = map[string][]TraceCursor{}
		r.cardsByWorkload = map[string][]string{}
	}
	a, b := workloadCursor(old), workloadCursor(next)
	r.terminal = replaceReportCursor(r.terminal, a, b)
	id := next.Request.ID
	delete(r.active, id)
	if next.CancellationOwner == "" && (next.Status == domain.WorkloadQueued || next.Status == domain.WorkloadWaiting || next.Status == domain.WorkloadPendingApproval || next.Status == domain.WorkloadRunning) {
		r.active[id] = true
	}
	for _, card := range r.cardsByWorkload[id] {
		r.cards[card] = replaceReportCursor(r.cards[card], a, nil)
	}
	cards := []string{}
	add := func(id string) {
		if id == "" {
			return
		}
		for _, v := range cards {
			if v == id {
				return
			}
		}
		cards = append(cards, id)
	}
	if next.Plan != nil {
		add(next.Plan.AcceleratorID)
	}
	for _, fact := range m.traceFacts[id] {
		for _, card := range fact.AcceleratorIDs {
			add(card)
		}
	}
	r.cardsByWorkload[id] = cards
	for _, card := range cards {
		r.cards[card] = replaceReportCursor(r.cards[card], nil, b)
	}
}
func (m *MemoryStore) indexTraceLoadLocked(old, next *domain.ResidencyTransition) {
	var a, b *TraceCursor
	if old != nil && old.FinishedAt != nil {
		a = &TraceCursor{*old.FinishedAt, old.ID}
	}
	if next != nil && next.FinishedAt != nil {
		b = &TraceCursor{*next.FinishedAt, next.ID}
	}
	m.reporting.loads = replaceReportCursor(m.reporting.loads, a, b)
}
func reportWindow(index []TraceCursor, since, until time.Time, cursor TraceCursor, limit int) []TraceCursor {
	start := sort.Search(len(index), func(i int) bool { return !index[i].FinishedAt.Before(since) && cursorLess(cursor, index[i]) })
	end := sort.Search(len(index), func(i int) bool { return !index[i].FinishedAt.Before(until) })
	if end < start {
		return nil
	}
	if limit > 0 && end > start+limit {
		end = start + limit
	}
	return index[start:end]
}
