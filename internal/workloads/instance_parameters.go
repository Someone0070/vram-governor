package workloads

import (
	"context"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// freedInstanceParameters is evaluated before node resolution, while the
// previous model can still occupy the cards. Transient free VRAM is irrelevant.
func (m *Manager) freedInstanceParameters(ctx context.Context, s domain.InstanceSpec) (domain.InstanceSpec, map[string]float64, error) {
	nodes := m.nodes
	if nodes == nil {
		nodes, _ = m.store.(store.NodeStore)
	}
	if nodes == nil {
		return s, nil, nil
	}
	inventory, err := nodes.ListNodes(ctx)
	if err != nil {
		return s, nil, err
	}
	total := map[string]float64{}
	for _, n := range inventory {
		if n.ID == s.NodeID {
			for _, c := range n.Accelerators {
				if containsString(s.Cards, c.ID) {
					total[c.ID] = float64(c.VRAMTotalMB)
				}
			}
		}
	}
	if len(total) != len(s.Cards) {
		return s, nil, nil
	}
	overheads := map[string][]float64{}
	speeds := map[string][]float64{}
	weights := 0.0
	kv := map[string]float64{}
	if backing, ok := m.store.(store.CapabilityStore); ok {
		var records []capability.Record
		err = store.WalkCapability(ctx, backing, store.CapabilityQuery{}, func(r capability.Record) { records = append(records, r) })
		if err != nil {
			return s, nil, err
		}
		targets := map[string][]string{}
		targetBytes := map[string]float64{}
		for _, r := range records {
			if r.Load == nil || r.Load.Outcome != "loaded" || r.Load.MemoryIncomplete {
				continue
			}
			o := r.Load
			targets[o.TargetID] = o.Cards
			targetBytes[o.TargetID] = float64(o.Identity.GGUF.Size)
			if o.Identity.MMProj != nil {
				targetBytes[o.TargetID] += float64(o.Identity.MMProj.Size)
			}
			for id, b := range o.Buffers {
				card := id
				if mapped := o.DeviceAccelerators[id]; mapped != "" {
					card = mapped
				}
				overheads[card] = append(overheads[card], b.Compute+b.Output)
			}
			if o.Model == s.ModelID {
				size := float64(o.Identity.GGUF.Size)
				if o.Identity.MMProj != nil {
					size += float64(o.Identity.MMProj.Size)
				}
				weights = size / (1 << 20)
				fit := capability.Fit([]capability.LoadObservation{*o}, o.Identity, o.Cards, o.Config)
				for id, c := range fit.Devices {
					if containsString(s.Cards, id) {
						kv[id] = c.PerToken*float64(s.Context) + c.PerSlot*float64(s.Slots)
					}
				}
			}
		}
		for _, r := range records {
			if r.Speed != nil && r.Speed.DecodeTPS > 0 {
				cards := targets[r.Speed.TargetID]
				if len(cards) == 1 {
					if size := targetBytes[r.Speed.TargetID]; size > 0 {
						speeds[cards[0]] = append(speeds[cards[0]], r.Speed.DecodeTPS*size)
					}
				}
			}
		}
	}
	overhead := map[string]capability.Distribution{}
	speed := map[string]capability.Distribution{}
	freed := map[string]float64{}
	for _, id := range s.Cards {
		overhead[id] = capability.Measure(overheads[id])
		speed[id] = capability.Measure(speeds[id])
		freed[id] = capability.FreedCapacity(total[id], overhead[id])
	}
	if len(s.TensorSplit) == 0 {
		s.TensorSplit = capability.TensorAllocation(s.Cards, total, overhead, speed, kv, weights)
	}
	return s, freed, nil
}
