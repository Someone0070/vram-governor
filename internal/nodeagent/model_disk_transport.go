package nodeagent

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"vram-governor/internal/wsproto"
)

func (p *commandProcessor) modelDisk() *modelDisk {
	p.diskOnce.Do(func() {
		p.disk = newModelDisk(p.cfg)
		p.disk.guard = &p.handleMu
		p.disk.loaded = func() map[string]bool {
			out := map[string]bool{}
			p.mu.Lock()
			warm := p.warmRAM
			manifests := append([]WarmRAMManifest{}, p.persistedWarm...)
			p.mu.Unlock()
			if warm != nil {
				manifests = append(manifests, warm.ManifestSnapshot()...)
			}
			for _, f := range manifests {
				out[f.Model] = true
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			advertised := map[string]bool{}
			unknown := false
			for _, server := range p.cfg.LlamaCPP.Servers {
				ad, e := DiscoverLlamaCPP(ctx, p.cfg.NodeID, server)
				if e != nil {
					unknown = true
					for model := range server.ModelPaths {
						out[model] = true
					}
					continue
				}
				for _, model := range ad.Models {
					advertised[model] = true
				}
				for _, model := range ad.ResidentModels {
					out[model] = true
				}
			}
			if unknown {
				for _, dir := range p.cfg.ModelDirectories {
					for _, f := range p.disk.scan(dir, true) {
						out[f.Model] = true
					}
				}
			}
			p.disk.mu.Lock()
			p.disk.advertised = advertised
			p.disk.mu.Unlock()
			m := p.instanceManager()
			m.mu.Lock()
			defer m.mu.Unlock()
			for _, entry := range m.entries {
				if entry.State != "stopped" && entry.State != "failed" {
					out[entry.Spec.ModelID] = true
				}
			}
			return out
		}
	})
	return p.disk
}
func (p *commandProcessor) handleDiskSync(ctx context.Context, c wsproto.CommandPayload) wsproto.CommandResultPayload {
	result := wsproto.CommandResultPayload{ID: c.ID, NodeID: p.cfg.NodeID, CompletedAt: time.Now().UTC()}
	b, e := json.Marshal(c.Args)
	var desired wsproto.DiskSync
	if e == nil {
		e = json.Unmarshal(b, &desired)
	}
	if e == nil {
		d := p.modelDisk()
		d.mu.Lock()
		stale := c.IssuedAt.Before(d.latest)
		if !stale {
			d.latest = c.IssuedAt
		}
		d.mu.Unlock()
		if stale {
			e = fmt.Errorf("stale disk plan")
		} else {
			e = d.sync(ctx, desired)
		}
	}
	d := p.modelDisk()
	d.mu.Lock()
	d.controlError = ""
	if e != nil {
		d.controlError = "disk plan rejected"
	}
	d.mu.Unlock()
	if e != nil {
		result.Error = "disk plan rejected: " + e.Error()
	} else {
		result.OK = true
		result.Result = map[string]any{"accepted": true}
	}
	return result
}

func modelDiskLoop(ctx context.Context, d *modelDisk, out chan<- wsproto.DiskInventoryPayload) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		report := d.inventory(ctx)
		select {
		case out <- report:
		case <-ctx.Done():
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}
