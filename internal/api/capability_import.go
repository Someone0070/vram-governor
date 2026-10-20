package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/store"
)

type CalibrationImportCount struct {
	Imported int
	Skipped  int
}

// ImportCalibrationFile performs one import without starting a server or touching runtime placement.
func ImportCalibrationFile(ctx context.Context, backing store.CapabilityStore, path string) (CalibrationImportCount, error) {
	result := CalibrationImportCount{}
	body, err := os.ReadFile(path)
	if err != nil {
		return result, err
	}
	var bindings []capability.CalibrationBinding
	if err := store.WalkCapability(ctx, backing, store.CapabilityQuery{Kind: "load"}, func(r capability.Record) {
		if r.Load == nil {
			return
		}
		o := r.Load
		if o.Source != "runtime" || o.Identity.GGUF.Path == "" {
			return
		}
		devices := o.DeviceAccelerators
		if devices == nil {
			devices = map[string]string{}
		}
		if len(o.Cards) == 1 && len(o.Config.Devices) == 1 {
			devices[o.Config.Devices[0]] = o.Cards[0]
		}
		bindings = append(bindings, capability.CalibrationBinding{Model: o.Model, NodeID: o.NodeID, TargetID: o.TargetID, Identity: o.Identity, Cards: o.Cards, Devices: devices, Config: o.Config})
	}); err != nil {
		return result, err
	}
	imported, err := capability.ImportCalibration(body, bindings)
	if err != nil {
		return result, err
	}
	result.Skipped = imported.Skipped
	hash := sha256.Sum256(body)
	source := hex.EncodeToString(hash[:])
	at := time.Now().UTC()
	for i, o := range imported.Loads {
		o.StartedAt, o.FinishedAt = at, at
		if err := backing.AppendCapability(ctx, capability.Record{ID: capability.CalibrationRecordID(source, i), At: at, Kind: "load", Load: &o}); err != nil {
			return result, err
		}
		result.Imported++
	}
	for i, s := range imported.Speeds {
		if err := backing.AppendCapability(ctx, capability.Record{ID: capability.CalibrationRecordID(source+":speed", i), At: at, Kind: "speed", Speed: &s}); err != nil {
			return result, err
		}
	}
	return result, nil
}
