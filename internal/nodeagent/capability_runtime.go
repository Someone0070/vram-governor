package nodeagent

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/wsproto"
)

type capabilityRuntime struct {
	unit         string
	values       map[string]string
	mapping      map[string]string
	descriptions map[string]string
	reason       []string
}

func capabilityPreset(path, model string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	defaults, selected := map[string]string{}, map[string]string{}
	section := ""
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		s := strings.TrimSpace(scan.Text())
		if strings.HasPrefix(s, "#") || strings.HasPrefix(s, ";") {
			continue
		}
		if strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]") {
			section = strings.TrimSpace(s[1 : len(s)-1])
			continue
		}
		k, v, ok := strings.Cut(s, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.Trim(strings.TrimSpace(v), "\"'")
		if section == "*" || section == "" {
			defaults[k] = v
		}
		if section == model {
			selected[k] = v
		}
	}
	for k, v := range selected {
		defaults[k] = v
	}
	return defaults, scan.Err()
}
func capabilityProcess(server LlamaCPPServerConfig) (string, []string, string) {
	u, err := url.Parse(server.Endpoint)
	if err != nil {
		return "", nil, ""
	}
	entries, _ := os.ReadDir("/proc")
	for _, entry := range entries {
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		base := filepath.Join("/proc", entry.Name())
		b, err := os.ReadFile(filepath.Join(base, "cmdline"))
		if err != nil {
			continue
		}
		args := strings.Split(strings.TrimRight(string(b), "\x00"), "\x00")
		if len(args) == 0 || !strings.Contains(filepath.Base(args[0]), "llama-server") {
			continue
		}
		values := capabilityArgs(args[1:])
		if values["port"] != u.Port() {
			continue
		}
		cg, _ := os.ReadFile(filepath.Join(base, "cgroup"))
		for _, part := range strings.FieldsFunc(string(cg), func(r rune) bool { return r == '/' || r == '\n' }) {
			if strings.HasPrefix(part, "llama-") && strings.HasSuffix(part, ".service") {
				return part, args[1:], filepath.Join(base, "exe")
			}
		}
	}
	return "", nil, ""
}
func capabilityRuntimeFor(ctx context.Context, node string, s LlamaCPPServerConfig, model string, telemetry []wsproto.AcceleratorTelemetry) capabilityRuntime {
	unit, args, exe := capabilityProcess(s)
	if s.JournalUnit != "" {
		unit = s.JournalUnit
	}
	values := capabilityArgs(args)
	for k, v := range capabilityArgs(s.RuntimeArgs) {
		values[k] = v
	}
	preset := s.PresetFile
	if preset == "" {
		preset = values["models-preset"]
	}
	r := capabilityRuntime{unit: unit, values: values, mapping: map[string]string{}, descriptions: map[string]string{}}
	if preset != "" {
		p, err := capabilityPreset(preset, model)
		if err != nil {
			r.reason = append(r.reason, "preset read: "+err.Error())
		} else {
			for k, v := range p {
				values[k] = v
			}
		}
	}
	// Runtime JSON is authoritative when it exposes child parameters.
	for _, path := range []string{"/models", "/props?model=" + url.QueryEscape(model)} {
		body, err := getJSON(ctx, strings.TrimRight(s.Endpoint, "/")+path)
		if err == nil {
			capabilityJSONValues(body, model, values)
		}
	}
	if values["model"] == "" {
		values["model"] = s.ModelPaths[model]
	}
	for name, index := range s.DeviceAcceleratorIndexes {
		r.mapping[name] = fmt.Sprintf("%s-gpu%d", node, index)
	}
	if exe != "" {
		out, err := exec.CommandContext(ctx, exe, "--list-devices").CombinedOutput()
		if err == nil {
			for _, line := range strings.Split(string(out), "\n") {
				name, desc, ok := strings.Cut(strings.TrimSpace(line), ":")
				if !ok {
					continue
				}
				r.descriptions[name] = desc
			}
		}
	}
	r.mapping = capabilityBindDevices(node, s, values, r.mapping, r.descriptions, telemetry)
	if unit == "" {
		r.reason = append(r.reason, "router journal unit unavailable")
	}
	return r
}
func capabilityJSONValues(body []byte, model string, values map[string]string) {
	var v any
	if json.Unmarshal(body, &v) != nil {
		return
	}
	aliases := map[string]string{"n_ctx": "ctx-size", "n_parallel": "parallel", "model_path": "model", "model_draft": "model-draft", "flash_attn": "flash-attn", "cache_type_k": "cache-type-k", "cache_type_v": "cache-type-v", "swa_full": "swa-full", "tensor_split": "tensor-split", "build_number": "build-number", "build_commit": "build-commit", "mmproj_path": "mmproj", "total_slots": "parallel"}
	var visit func(any)
	visit = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			if id, ok := x["id"].(string); ok && id != model {
				return
			}
			for k, v := range x {
				if k == "default_generation_settings" || k == "generation_settings" || k == "slots" {
					continue
				}
				key := k
				if a, ok := aliases[k]; ok {
					key = a
				}
				switch value := v.(type) {
				case string:
					values[key] = value
				case float64:
					values[key] = strconv.FormatFloat(value, 'f', -1, 64)
				case bool:
					values[key] = strconv.FormatBool(value)
				case []any:
					if key == "devices" || key == "device" || key == "tensor-split" {
						var ss []string
						for _, e := range value {
							ss = append(ss, fmt.Sprint(e))
						}
						if key == "devices" {
							key = "device"
						}
						values[key] = strings.Join(ss, ",")
					} else {
						visit(value)
					}
				case map[string]any:
					visit(value)
				}
			}
		case []any:
			for _, e := range x {
				visit(e)
			}
		}
	}
	visit(v)
}

// capabilityModelsDirPath finds a router model in --models-dir: either
// <id>.gguf or a directory <id>/ holding the weights (first shard) beside
// an mmproj file.
func capabilityModelsDirPath(dir, model string) string {
	if dir == "" || model == "" {
		return ""
	}
	for _, candidate := range []string{filepath.Join(dir, model), filepath.Join(dir, model+".gguf")} {
		st, err := os.Stat(candidate)
		if err != nil {
			continue
		}
		if st.Mode().IsRegular() {
			return candidate
		}
		if !st.IsDir() {
			continue
		}
		entries, err := os.ReadDir(candidate)
		if err != nil {
			continue
		}
		var weights []string
		for _, entry := range entries {
			name := strings.ToLower(entry.Name())
			if strings.HasSuffix(name, ".gguf") && !strings.HasPrefix(name, "mmproj") {
				weights = append(weights, entry.Name())
			}
		}
		if len(weights) > 0 {
			sort.Strings(weights)
			return filepath.Join(candidate, weights[0])
		}
	}
	return ""
}

func capabilityFile(path string) (capability.File, error) {
	if path == "" {
		return capability.File{}, fmt.Errorf("model path unknown")
	}
	real, err := filepath.EvalSymlinks(path)
	if err != nil {
		return capability.File{}, err
	}
	real, err = filepath.Abs(real)
	if err != nil {
		return capability.File{}, err
	}
	st, err := os.Stat(real)
	if err != nil {
		return capability.File{}, err
	}
	if !st.Mode().IsRegular() {
		return capability.File{}, fmt.Errorf("model is not regular")
	}
	return capability.File{Path: real, Size: st.Size(), MTimeNS: st.ModTime().UnixNano()}, nil
}
func capabilityJournal(ctx context.Context, unit string, start, end time.Time) (string, error) {
	if unit == "" {
		return "", fmt.Errorf("journal unit unknown")
	}
	out, err := exec.CommandContext(ctx, "journalctl", "--no-pager", "-o", "cat", "--unit", unit, "--since", fmt.Sprintf("@%d", start.Add(-time.Second).Unix()), "--until", fmt.Sprintf("@%d", end.Add(time.Second).Unix())).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("journal read: %w: %s", err, strings.TrimSpace(string(out)))
	}
	if strings.Contains(string(out), "permission") || strings.Contains(string(out), "not seeing messages") {
		return string(out), fmt.Errorf("journal access incomplete")
	}
	return string(out), nil
}

func capabilityBindDevices(node string, s LlamaCPPServerConfig, values map[string]string, explicit, descriptions map[string]string, telemetry []wsproto.AcceleratorTelemetry) map[string]string {
	mapping := map[string]string{}
	allowed := map[string]bool{}
	for _, index := range append([]int{s.AcceleratorIndex}, s.CompanionAcceleratorIndexes...) {
		allowed[fmt.Sprintf("%s-gpu%d", node, index)] = true
	}
	for name, id := range explicit {
		if allowed[id] {
			mapping[name] = id
		}
	}
	for name, desc := range descriptions {
		if _, ok := mapping[name]; ok {
			continue
		}
		var matches []string
		for _, gpu := range telemetry {
			if gpu.Name != "" && strings.Contains(strings.ToLower(desc), strings.ToLower(gpu.Name)) {
				matches = append(matches, fmt.Sprintf("%s-gpu%d", node, gpu.Index))
			}
		}
		if len(matches) == 1 && allowed[matches[0]] {
			mapping[name] = matches[0]
		}
	}
	devices := strings.Split(values["device"], ",")
	if len(devices) == 1 && devices[0] != "" && len(s.CompanionAcceleratorIndexes) == 0 {
		if _, ok := mapping[devices[0]]; !ok {
			mapping[devices[0]] = fmt.Sprintf("%s-gpu%d", node, s.AcceleratorIndex)
		}
	}
	if values["device"] != "" {
		selected := map[string]bool{}
		for _, device := range devices {
			selected[device] = true
		}
		for name := range mapping {
			if !selected[name] {
				delete(mapping, name)
			}
		}
	}
	return mapping
}
