package nodeagent

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"vram-governor/internal/capability"
)

var capabilityBufferRE = regexp.MustCompile(`(\S+) (?:(SWA|non-SWA) )?(model|KV|RS|compute|output) buffer size = +([0-9.]+) MiB`)
var capabilityOOMRE = regexp.MustCompile(`(?i)(out of memory|allocation fail|failed to alloc|allocat[^\n]*failed|cudaMalloc[^\n]*(fail|error)|VK_ERROR_OUT_OF_DEVICE_MEMORY)`)

func parseCapabilityJournal(log string, mapping map[string]string) (map[string]capability.Buffers, bool, []string) {
	out := map[string]capability.Buffers{}
	var reasons []string
	seen := map[string]bool{}
	for _, match := range capabilityBufferRE.FindAllStringSubmatch(log, -1) {
		name := match[1]
		device, ok := mapping[name]
		if !ok {
			device = name
			if !seen[name] {
				reasons = append(reasons, "unmapped device: "+name)
				seen[name] = true
			}
		}
		value, err := strconv.ParseFloat(match[4], 64)
		if err != nil {
			reasons = append(reasons, "invalid buffer size")
			continue
		}
		b := out[device]
		switch match[3] {
		case "model":
			b.Model += value
		case "KV":
			if match[2] == "SWA" {
				b.SWAKV += value
			} else {
				b.KV += value
			}
		case "RS":
			b.RS += value
		case "compute":
			b.Compute += value
		case "output":
			b.Output += value
		}
		out[device] = b
	}
	if len(out) == 0 {
		reasons = append(reasons, "journal has no buffer lines")
	}
	for _, id := range mapping {
		b, ok := out[id]
		if !ok || b.Model <= 0 {
			reasons = append(reasons, fmt.Sprintf("missing model buffers: %s", id))
		}
	}
	return out, capabilityOOMRE.MatchString(log), reasons
}
func capabilityArgs(args []string) map[string]string {
	out := map[string]string{}
	aliases := map[string]string{"c": "ctx-size", "np": "parallel", "dev": "device", "ts": "tensor-split", "fa": "flash-attn", "ctk": "cache-type-k", "ctv": "cache-type-v", "m": "model", "md": "model-draft"}
	for i := 0; i < len(args); i++ {
		s := args[i]
		if !strings.HasPrefix(s, "-") {
			continue
		}
		s = strings.TrimLeft(s, "-")
		key, value, has := strings.Cut(s, "=")
		if !has {
			value = "true"
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
				i++
				value = args[i]
			}
		}
		if k, ok := aliases[key]; ok {
			key = k
		}
		out[key] = value
	}
	return out
}
func capabilityConfig(values map[string]string) capability.Config {
	c := capability.Config{Flags: map[string]string{}}
	c.Context, _ = strconv.Atoi(values["ctx-size"])
	c.Slots, _ = strconv.Atoi(values["parallel"])
	for _, key := range []string{"mtp", "model-draft", "spec-type", "draft-max", "draft-min", "spec-draft-n-max", "spec-draft-n-min", "flash-attn", "cache-type-k", "cache-type-v", "swa-full", "ctx-checkpoints", "checkpoint-min-step", "cache-ram", "cache-idle-slots", "slot-prompt-similarity", "kv-unified", "split-mode", "n-gpu-layers", "mmproj-device"} {
		if v, ok := values[key]; ok {
			c.Flags[key] = v
		}
	}
	if v := values["device"]; v != "" {
		c.Devices = strings.Split(v, ",")
	}
	c.TensorSplit = values["tensor-split"]
	return c
}
