package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"

	"vram-governor/internal/planner"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

func (m *Manager) ObserveDisk(inv planner.DiskInventory) {
	b, _ := json.Marshal(inv)
	var copy planner.DiskInventory
	_ = json.Unmarshal(b, &copy)
	m.planner.mu.Lock()
	if m.planner.disks == nil {
		m.planner.disks = map[string]planner.DiskInventory{}
	}
	m.planner.disks[inv.NodeID] = copy
	delete(m.planner.diskInvalid, inv.NodeID)
	m.planner.lastDigest = ""
	m.planner.mu.Unlock()
	m.signal()
}
func (m *Manager) DiskMode() string {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	if m.planner.diskMode == "" {
		return "shadow"
	}
	return m.planner.diskMode
}
func (m *Manager) SetDiskMode(ctx context.Context, mode string) error {
	if mode == "" {
		mode = "shadow"
	}
	if mode != "off" && mode != "shadow" && mode != "live" {
		return fmt.Errorf("workloads.planner.disk_mode must be off, shadow or live")
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	backing, ok := m.store.(store.PlannerExecutorStore)
	if !ok {
		return fmt.Errorf("planner executor store unavailable")
	}
	v, e := backing.GetPlannerRuntime(ctx)
	if e != nil && e != store.ErrNotFound {
		return e
	}
	if v.Mode == "" {
		v.Mode = "shadow"
	}
	v.DiskMode = mode
	if e = backing.SavePlannerRuntime(ctx, v); e != nil {
		return e
	}
	m.planner.diskMode = mode
	m.planner.lastDigest = ""
	m.signal()
	return nil
}
func (m *Manager) ConfigureDisk(ctx context.Context, mode string) error {
	if backing, ok := m.store.(store.PlannerExecutorStore); ok {
		if v, e := backing.GetPlannerRuntime(ctx); e == nil && v.DiskMode != "" {
			m.planner.mu.Lock()
			m.planner.diskMode = v.DiskMode
			m.planner.mu.Unlock()
			return nil
		}
	}
	return m.SetDiskMode(ctx, mode)
}

// DiskPlans is read-only. The API sender applies the independent disk kill
// switch at dispatch time; shadow exposes exactly the same proposed actions.
func (m *Manager) DiskPlans(ctx context.Context, hints map[string]wsproto.WarmHintPayload) (map[string]wsproto.DiskSync, planner.Plan, error) {
	s, e := m.PlannerSnapshot(ctx)
	if e != nil {
		return nil, planner.Plan{}, e
	}
	for ni := range s.Disks {
		inv := &s.Disks[ni]
		for fi := range inv.Files {
			f := &inv.Files[fi]
			for _, pin := range hints[inv.NodeID].Ranked {
				if pin.Model == f.Model && pin.ArrivalRate > 0 && pin.HorizonSeconds > 0 {
					f.DemandWithinHorizon = true
				}
			}
		}
	}
	// Reattach after demand protections so the search cannot reclaim a hot file.
	s = planner.AttachDisk(s)
	// Outside live mode no fetch or eviction is sent (DiskDispatch strips
	// them), and one search ran 40 s+ of CPU on a deep queue (2026-11-22).
	plan := planner.Plan{NoSearchReason: "disk mode " + m.DiskMode() + ": fetches and evictions are not sent"}
	if m.DiskMode() == "live" {
		plan = planner.Search(s)
	}
	out := map[string]wsproto.DiskSync{}
	for _, inv := range s.Disks {
		out[inv.NodeID] = wsproto.DiskSync{LeaseSeconds: 30, Fetches: []planner.DiskFetch{}, Evictions: []planner.DiskFile{}, Demand: []string{}}
	}
	for _, a := range plan.Actions {
		if a.Kind != "fetch" && a.Kind != "evict" {
			continue
		}
		desired := out[a.NodeID]
		if a.Kind == "fetch" && a.Fetch != nil {
			desired.Fetches = append(desired.Fetches, *a.Fetch)
		}
		if a.Kind == "evict" {
			for _, inv := range s.Disks {
				if inv.NodeID == a.NodeID {
					for _, f := range inv.Files {
						if f.Path == a.Path {
							desired.Evictions = append(desired.Evictions, f)
						}
					}
				}
			}
		}
		out[a.NodeID] = desired
	}
	for node, desired := range out {
		for _, j := range s.Jobs {
			desired.Demand = appendUnique(desired.Demand, j.Model)
		}
		for _, pin := range hints[node].Ranked {
			if pin.ArrivalRate > 0 && pin.HorizonSeconds > 0 {
				desired.Demand = appendUnique(desired.Demand, pin.Model)
			}
		}
		sort.Strings(desired.Demand)
		out[node] = desired
	}
	return out, plan, nil
}

func (m *Manager) DiskInventories() []planner.DiskInventory {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	out := []planner.DiskInventory{}
	for _, v := range m.planner.disks {
		out = append(out, v)
	}
	b, _ := json.Marshal(out)
	_ = json.Unmarshal(b, &out)
	sort.Slice(out, func(i, j int) bool { return out[i].NodeID < out[j].NodeID })
	return out
}

// DiskDispatch rechecks both switches immediately before the API sends a plan.
func (m *Manager) DiskDispatch(desired wsproto.DiskSync) wsproto.DiskSync {
	if m.DiskMode() != "live" || m.PlannerMode() == "off" {
		desired.Fetches = nil
		desired.Evictions = nil
	}
	return desired
}
