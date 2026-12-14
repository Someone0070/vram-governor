package workloads

import (
	"time"

	"vram-governor/internal/domain"
)

// modelAffinityWindow bounds how far a queued request may be pulled ahead of
// earlier ones to run next to others for the same model. Requests for models
// a, b, a, c, a that arrive together run a, a, a, b, c on a contended GPU
// instead of loading a model three times; a request is never passed over by
// one that arrived more than this much later.
var modelAffinityWindow = 60 * time.Second

// groupByModelAffinity reorders an admission-ordered queue: within one
// priority, requests for the same model that arrived within the window run
// back to back, and a group whose model is already loaded goes first among
// groups that arrived within the window of each other. Rows without a model
// (ComfyUI, mock) and rows that are not queued keep their place. Every row is
// still evaluated each pass, so a model that fits on another GPU still starts
// at once; this only decides who goes first where requests compete.
func groupByModelAffinity(rows []*domain.Workload, resident map[string]bool, window time.Duration) []*domain.Workload {
	if window <= 0 || len(rows) < 3 {
		return rows
	}
	queued := func(w *domain.Workload) bool {
		return w.CancellationOwner == "" && (w.Status == domain.WorkloadQueued || w.Status == domain.WorkloadWaiting)
	}
	out := make([]*domain.Workload, 0, len(rows))
	taken := make([]bool, len(rows))
	models := make([]string, len(rows))
	for i, w := range rows {
		// Deadline work keeps its deadline order.
		if queued(w) && w.Request.Deadline == nil {
			models[i] = workloadModel(w)
		}
	}
	// Each iteration places at least one row, so the loop ends.
	for i := 0; i < len(rows); {
		if taken[i] {
			i++
			continue
		}
		head := rows[i]
		if models[i] == "" {
			taken[i] = true
			out = append(out, head)
			continue
		}
		// Among groups starting within the window of this head (same
		// priority), a loaded model goes first; the head is then placed on a
		// later iteration, still ahead of anything that arrived after it.
		lead := i
		if !resident[models[i]] {
			for j := i + 1; j < len(rows); j++ {
				if taken[j] || models[j] == "" || effectiveWorkloadPriority(rows[j]) != effectiveWorkloadPriority(head) {
					continue
				}
				if rows[j].CreatedAt.Sub(head.CreatedAt) > window {
					break
				}
				if resident[models[j]] {
					lead = j
					break
				}
			}
		}
		anchor := rows[lead]
		for j := lead; j < len(rows); j++ {
			if taken[j] || models[j] != models[lead] || effectiveWorkloadPriority(rows[j]) != effectiveWorkloadPriority(anchor) {
				continue
			}
			if rows[j].CreatedAt.Sub(anchor.CreatedAt) > window {
				break
			}
			taken[j] = true
			out = append(out, rows[j])
		}
	}
	for i := range rows {
		if !taken[i] {
			out = append(out, rows[i])
		}
	}
	return out
}

// residentModelSet is every model a runtime currently reports loaded.
func (m *Manager) residentModelSet() map[string]bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]bool)
	for _, target := range m.targets {
		for _, model := range target.ResidentModels {
			out[model] = true
		}
	}
	return out
}
