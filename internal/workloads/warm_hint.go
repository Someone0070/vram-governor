package workloads

import (
	"context"
	"sort"

	"vram-governor/internal/domain"
)

// QueuedModelsByNode lists, per node, the models with work waiting for it -
// queued or waiting jobs first (oldest first), then running ones - so the
// node can keep their files in RAM before the jobs start. A model counts for
// every node with a route that holds it.
func (m *Manager) QueuedModelsByNode(ctx context.Context) map[string][]string {
	rows, err := m.listWorkloads(ctx)
	if err != nil {
		return nil
	}
	type demand struct {
		model   string
		running bool
		at      int64
	}
	var wanted []demand
	for _, row := range rows {
		if row.CancellationOwner != "" {
			continue
		}
		switch row.Status {
		case domain.WorkloadQueued, domain.WorkloadWaiting, domain.WorkloadRunning:
		default:
			continue
		}
		model := workloadModel(row)
		if model == "" {
			continue
		}
		wanted = append(wanted, demand{model: model, running: row.Status == domain.WorkloadRunning, at: row.CreatedAt.UnixNano()})
	}
	sort.SliceStable(wanted, func(i, j int) bool {
		if wanted[i].running != wanted[j].running {
			return !wanted[i].running
		}
		return wanted[i].at < wanted[j].at
	})
	nodesOf := map[string][]string{}
	for _, target := range m.Targets() {
		if target.NodeID == "" {
			continue
		}
		for model := range target.ModelPools {
			nodesOf[model] = appendUnique(nodesOf[model], target.NodeID)
		}
		for _, model := range target.Models {
			nodesOf[model] = appendUnique(nodesOf[model], target.NodeID)
		}
	}
	out := map[string][]string{}
	for _, d := range wanted {
		for _, node := range nodesOf[d.model] {
			out[node] = appendUnique(out[node], d.model)
		}
	}
	return out
}

func appendUnique(list []string, value string) []string {
	for _, existing := range list {
		if existing == value {
			return list
		}
	}
	return append(list, value)
}
