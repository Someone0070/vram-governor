package capability

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

type CalibrationBinding struct {
	Model    string
	NodeID   string
	TargetID string
	Identity Identity
	Cards    []string
	Devices  map[string]string
	Config   Config
}
type CalibrationImport struct {
	Loads   []LoadObservation
	Speeds  []SpeedObservation
	Skipped int
}

// Calibration caches omit paths and sometimes buffers; bindings supply identities already observed on a node.
func ImportCalibration(body []byte, bindings []CalibrationBinding) (CalibrationImport, error) {
	result := CalibrationImport{}
	var cache map[string]json.RawMessage
	if err := json.Unmarshal(body, &cache); err != nil {
		return result, err
	}
	keys := make([]string, 0, len(cache))
	for key := range cache {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		raw := cache[key]
		var row map[string]json.RawMessage
		if json.Unmarshal(raw, &row) != nil || row == nil {
			result.Skipped++
			continue
		}
		parts := strings.Split(key, "|")
		offset, role := 0, ""
		switch parts[0] {
		case "role":
			if len(parts) < 6 {
				result.Skipped++
				continue
			}
			offset = 2
			role = parts[1]
		case "sweep", "mtp":
			offset = 1
		case "slotcost":
			if len(parts) < 5 || parts[1] != "v2" {
				result.Skipped++
				continue
			}
			offset = 2
		}
		if len(parts) < offset+3 {
			result.Skipped++
			continue
		}
		model := parts[offset]
		size, e1 := strconv.ParseInt(parts[offset+1], 10, 64)
		mtime, e2 := strconv.ParseInt(parts[offset+2], 10, 64)
		if e1 != nil || e2 != nil || size <= 0 {
			result.Skipped++
			continue
		}
		number := func(k string) float64 { var n float64; _ = json.Unmarshal(row[k], &n); return n }
		text := func(k string) string { var s string; _ = json.Unmarshal(row[k], &s); return s }
		if number("pool") <= 0 && number("tg") <= 0 && number("tg1") <= 0 && number("tgN") <= 0 && number("slot_tokens") == 0 && row["slot_tokens"] == nil && row["memory"] == nil && row["buffers"] == nil {
			result.Skipped++
			continue
		}
		values := map[string]string{}
		for k, v := range row {
			var s string
			if json.Unmarshal(v, &s) == nil {
				values[k] = s
			}
		}
		c := Config{Context: int(number("context")), Slots: int(number("slots")), Flags: map[string]string{}, TensorSplit: text("tensor-split")}
		if c.Context == 0 {
			c.Context = int(number("pool"))
		}
		if c.TensorSplit == "" {
			c.TensorSplit = text("tensor_split")
		}
		if d := text("device"); d != "" {
			c.Devices = strings.Split(d, ",")
		}
		for _, flag := range []string{"mtp", "cache-type-k", "cache-type-v", "swa-full", "flash-attn", "split-mode", "kv-unified"} {
			if v, ok := values[flag]; ok {
				c.Flags[flag] = v
			}
		}
		if parts[0] == "mtp" || (parts[0] == "slotcost" && parts[len(parts)-1] == "mtp") {
			c.Flags["mtp"] = "true"
		}
		o := LoadObservation{Model: model, TargetID: "calibration:" + role, Identity: Identity{GGUF: File{Size: size, MTimeNS: mtime * 1e9}}, Cards: append([]string(nil), c.Devices...), Config: c, BuildID: text("build"), Source: "calibration", Outcome: "loaded", Tier: "unknown", WallSeconds: number("load_s"), Calibration: append(json.RawMessage(nil), raw...), MemoryIncomplete: true, Incomplete: []string{"calibration cache omits pre-load memory and cache residency"}}
		mapping := map[string]string{}
		for _, binding := range bindings {
			if binding.Model == model && binding.Identity.GGUF.Size == size && binding.Identity.GGUF.MTimeNS/1e9 == mtime && (role == "" || strings.HasSuffix(binding.TargetID, role) || (len(c.Devices) > 0 && CardKey(c.Devices) == CardKey(binding.Config.Devices) && c.TensorSplit == binding.Config.TensorSplit)) {
				o.NodeID, o.TargetID, o.Identity, o.Cards = binding.NodeID, binding.TargetID, binding.Identity, append([]string(nil), binding.Cards...)
				mapping = binding.Devices
				o.DeviceAccelerators = mapping
				break
			}
		}
		if len(o.Cards) == 0 && len(parts) > offset+3 {
			for _, d := range strings.Split(parts[offset+3], ";") {
				name, _, ok := strings.Cut(d, ":")
				if ok && name != "" {
					o.Cards = append(o.Cards, name)
				}
			}
		}
		if len(o.Cards) == 0 {
			o.Cards = []string{"unknown"}
			o.Incomplete = append(o.Incomplete, "calibration card set unavailable")
		}
		if o.Identity.GGUF.Path == "" {
			o.Incomplete = append(o.Incomplete, "calibration GGUF realpath unavailable")
		}
		var memory map[string]map[string]float64
		_ = json.Unmarshal(row["memory"], &memory)
		if memory == nil {
			_ = json.Unmarshal(row["buffers"], &memory)
		}
		o.Buffers = map[string]Buffers{}
		for name, b := range memory {
			device := mapping[name]
			if device == "" {
				device = name
				if len(mapping) > 0 {
					o.Incomplete = append(o.Incomplete, "unmapped calibration device: "+name)
				}
			}
			o.Buffers[device] = Buffers{Model: b["model"] + b["projector"], KV: b["KV"] + b["non-SWA KV"], SWAKV: b["SWA KV"], RS: b["RS"], Compute: b["compute"], Output: b["output"]}
		}
		// A pool is a successful capacity bound, not the context of a separate buffer probe.
		if len(memory) > 0 && number("context") > 0 && c.Slots > 0 {
			o.MemoryIncomplete = false
		} else {
			o.Incomplete = append(o.Incomplete, "buffer measurement context unavailable")
		}
		result.Loads = append(result.Loads, o)
		var curve []struct {
			Concurrency int     `json:"concurrency"`
			TG          float64 `json:"tg"`
			PP          float64 `json:"pp"`
		}
		_ = json.Unmarshal(row["curve"], &curve)
		if len(curve) > 0 {
			for _, point := range curve {
				if point.Concurrency > 0 && point.TG > 0 && point.PP > 0 {
					result.Speeds = append(result.Speeds, SpeedObservation{Model: model, TargetID: o.TargetID, Concurrency: point.Concurrency, PromptTPS: point.PP / float64(point.Concurrency), DecodeTPS: point.TG / float64(point.Concurrency), Curve: true})
				}
			}
		} else {
			decode := number("tg1")
			if decode == 0 {
				decode = number("tg")
			}
			if decode > 0 && number("pp") > 0 {
				result.Speeds = append(result.Speeds, SpeedObservation{Model: model, TargetID: o.TargetID, Concurrency: 1, PromptTPS: number("pp"), DecodeTPS: decode})
			}
			if number("tgN") > 0 && c.Slots > 1 {
				result.Speeds = append(result.Speeds, SpeedObservation{Model: model, TargetID: o.TargetID, Concurrency: c.Slots, PromptTPS: number("pp"), DecodeTPS: number("tgN") / float64(c.Slots)})
			}
		}
	}
	return result, nil
}
func CalibrationRecordID(source string, index int) string {
	return fmt.Sprintf("calibration:%s:%d", source, index)
}
