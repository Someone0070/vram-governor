package nodeagent

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"vram-governor/internal/wsproto"
)

// executeRuntimePack crosses the node agent's privilege boundary through one
// root-owned helper. The helper path and operation set are fixed; signed
// command data is sent as JSON on stdin and never interpolated into a shell.
type runtimePackProgressFunc func(phase string, percent int)
type runtimePackProgressKey struct{}

func withRuntimePackProgress(ctx context.Context, fn runtimePackProgressFunc) context.Context {
	return context.WithValue(ctx, runtimePackProgressKey{}, fn)
}

var packPercentPattern = regexp.MustCompile(`(?:^|\s)progress\s+([0-9]{1,3})(?:\s|$)`)

func parsePackProgressLine(line string) (phase string, percent int, ok bool) {
	line = strings.TrimSpace(line)
	if !strings.HasPrefix(line, "speech-pack:") {
		return "", 0, false
	}
	phase = strings.TrimSpace(strings.TrimPrefix(line, "speech-pack:"))
	if phase == "" {
		return "", 0, false
	}
	if match := packPercentPattern.FindStringSubmatch(phase); len(match) == 2 {
		var value int
		_, _ = fmt.Sscanf(match[1], "%d", &value)
		if value <= 100 {
			percent = value
		}
	}
	return phase, percent, true
}

func executeRuntimePack(ctx context.Context, command wsproto.CommandPayload, configs ...*Config) (map[string]any, string) {
	pack, _ := command.Args["pack"].(string)
	if pack != "speech" && pack != "llm" && pack != "comfy" {
		return nil, "pack is not allowlisted"
	}
	models := []string{}
	switch values := command.Args["models"].(type) {
	case []string:
		models = append(models, values...)
	case []any:
		for _, value := range values {
			model, ok := value.(string)
			if !ok || strings.TrimSpace(model) == "" || len(model) > 256 {
				return nil, "model identifier is invalid"
			}
			models = append(models, model)
		}
	case nil:
	default:
		return nil, "models must be a list"
	}
	if len(models) > 256 {
		return nil, "models list exceeds the limit"
	}
	if strings.TrimSuffix(command.Command, "_pack") == "install" && len(configs) > 0 && configs[0] != nil {
		if err := fetchAndStageRuntimePack(ctx, configs[0]); err != nil {
			return map[string]any{"phase": "failed", "last_log_line": "pack bundle staging failed"}, err.Error()
		}
	}
	if pack == "speech" && (command.Command == "remove_pack" || len(configs) > 0 && configs[0] != nil && hasPackTargets(configs[0], "speech")) {
		progress, _ := ctx.Value(runtimePackProgressKey{}).(runtimePackProgressFunc)
		if err := waitForRuntimeRoutesIdle(ctx, configs[0], progress); err != nil {
			return map[string]any{"phase": "failed", "runtime_targets_changed": true}, err.Error()
		}
	}
	routeMaintenanceStarted := pack == "speech" && command.Command == "remove_pack" || pack == "speech" && len(configs) > 0 && configs[0] != nil && hasPackTargets(configs[0], "speech")
	request, err := json.Marshal(map[string]any{"action": strings.TrimSuffix(command.Command, "_pack"), "pack": pack, "models": models, "idempotency_key": command.IdempotencyKey})
	if err != nil {
		return map[string]any{"runtime_targets_changed": routeMaintenanceStarted}, "pack request could not be encoded"
	}
	deadline, cancel := context.WithTimeout(ctx, 20*time.Minute)
	defer cancel()
	progress, _ := ctx.Value(runtimePackProgressKey{}).(runtimePackProgressFunc)
	var logLines []string
	phase, percent := "", 0
	result, _, err := packHelperExchange(deadline, request, func(line string) {
		logLines = append(logLines, line)
		if next, value, ok := parsePackProgressLine(line); ok {
			phase = next
			if value > 0 {
				percent = value
			}
			if progress != nil {
				progress(phase, percent)
			}
		}
	})
	stderrText := strings.Join(logLines, string(rune(10)))
	if err != nil {
		if deadline.Err() != nil {
			return map[string]any{"phase": "failed", "last_log_line": "pack helper timed out", "runtime_targets_changed": routeMaintenanceStarted}, "pack helper failed or timed out"
		}
		return map[string]any{"phase": "failed", "last_log_line": lastPackLogLine(stderrText), "runtime_targets_changed": routeMaintenanceStarted}, err.Error()
	}
	if ok, _ := result["ok"].(bool); !ok {
		message, _ := result["error"].(string)
		if routeMaintenanceStarted {
			result["runtime_targets_changed"] = true
		}
		return result, message
	}
	result["phase"] = "complete"
	result["percent"] = 100
	result["last_log_line"] = lastPackLogLine(stderrText)
	if len(configs) > 0 && configs[0] != nil {
		if message := updateRuntimePackRoutes(ctx, configs[0], command, result); message != "" {
			result["phase"] = "failed"
			result["runtime_targets_changed"] = true
			return result, message
		}
		if pack == "speech" {
			result["runtime_targets_changed"] = true
		}
	}
	return result, ""
}

type runtimePackTargetState struct {
	Targets []wsproto.AdapterAdvertisement `json:"targets"`
}

func runtimePackTargetsPath(cfg *Config) string {
	return cfg.CommandStatePath + ".runtime-targets.json"
}

func loadRuntimePackTargets(cfg *Config) error {
	data, err := os.ReadFile(runtimePackTargetsPath(cfg))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var state runtimePackTargetState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}
	for _, target := range state.Targets {
		if !strings.HasPrefix(target.ID, cfg.NodeID+"-") || !strings.Contains(target.ID, "-speech-gpu") || target.Adapter != "speech" || target.Endpoint == "" || target.AcceleratorIndex < 0 || target.Slots <= 0 {
			return fmt.Errorf("persisted runtime pack target is invalid")
		}
	}
	cfg.RuntimePackTargets = state.Targets
	return nil
}

func saveRuntimePackTargets(cfg *Config) error {
	path := runtimePackTargetsPath(cfg)
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return err
	}
	data, err := json.MarshalIndent(runtimePackTargetState{Targets: cfg.RuntimePackTargets}, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".runtime-targets-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}

var runtimeTunnelForwardPattern = regexp.MustCompile(`(?:^|\s)-R\s+127\.0\.0\.1:([0-9]+):127\.0\.0\.1:([0-9]+)`)

func allocateRuntimeTunnelPort(start, end int, unit string, endpoints []string) (int, error) {
	if start < 1024 || end < start || end > 65535 || end-start > 1024 {
		return 0, fmt.Errorf("runtime tunnel port range is invalid")
	}
	used := map[int]struct{}{}
	for _, match := range runtimeTunnelForwardPattern.FindAllStringSubmatch(unit, -1) {
		port, _ := strconv.Atoi(match[1])
		used[port] = struct{}{}
	}
	for _, endpoint := range endpoints {
		parsed, err := url.Parse(endpoint)
		if err != nil {
			continue
		}
		if port, err := strconv.Atoi(parsed.Port()); err == nil {
			used[port] = struct{}{}
		}
	}
	for port := start; port <= end; port++ {
		if _, ok := used[port]; !ok {
			return port, nil
		}
	}
	return 0, fmt.Errorf("runtime tunnel port range is exhausted")
}

func updateRuntimePackRoutes(ctx context.Context, cfg *Config, command wsproto.CommandPayload, result map[string]any) string {
	pack, _ := command.Args["pack"].(string)
	progress, _ := ctx.Value(runtimePackProgressKey{}).(runtimePackProgressFunc)
	if progress == nil {
		progress = func(string, int) {}
	}
	waitIdle := runtimePackWaitIdle
	tunnelHelper := runtimePackTunnelHelper
	if pack != "speech" {
		return ""
	}
	install := command.Command == "install_pack"
	if !install && command.Command != "remove_pack" {
		return "unsupported runtime pack action"
	}
	if install {
		port, ok := integerResult(result["port"])
		if !ok || port < 1 || port > 65535 {
			return "speech pack did not report a valid local port"
		}
		targets, err := buildSpeechPackTargetsWithVRAM(cfg.NodeID, port, result, command.Args["models"], runtimePackVRAM())
		if err != nil {
			return err.Error()
		}
		remotePort := existingPackPort(cfg.RuntimePackTargets, cfg.NodeID, pack)
		reusedPort := remotePort != 0
		if remotePort == 0 {
			remotePort, err = allocateRuntimeTunnelPort(cfg.RuntimeTunnel.PortRangeStart, cfg.RuntimeTunnel.PortRangeEnd, readTunnelUnit(cfg.RuntimeTunnel.Unit), configuredAdvertisedEndpoints(cfg))
		}
		if err != nil {
			return err.Error()
		}
		if remotePort == 0 {
			return "runtime tunnel port allocation failed"
		}
		if err := waitIdle(ctx, cfg, progress); err != nil {
			return err.Error()
		}
		if err := tunnelHelper(ctx, map[string]any{"action": "tunnel_add", "pack": pack, "remote_port": remotePort, "local_port": port, "port_range_start": cfg.RuntimeTunnel.PortRangeStart, "port_range_end": cfg.RuntimeTunnel.PortRangeEnd, "owned_remote_port": reusedPort, "advertised_endpoints": advertisedEndpoints(cfg.RuntimePackTargets)}); err != nil {
			return err.Error()
		}
		oldTargets := append([]wsproto.AdapterAdvertisement(nil), cfg.RuntimePackTargets...)
		for i := range targets {
			targets[i].Endpoint = fmt.Sprintf("http://127.0.0.1:%d/gpu%d", remotePort, targets[i].AcceleratorIndex)
		}
		kept := cfg.RuntimePackTargets[:0]
		for _, target := range cfg.RuntimePackTargets {
			if !strings.HasPrefix(target.ID, cfg.NodeID+"-speech-") {
				kept = append(kept, target)
			}
		}
		cfg.RuntimePackTargets = append(kept, targets...)
		if err := saveRuntimePackTargets(cfg); err != nil {
			cfg.RuntimePackTargets = oldTargets
			if !reusedPort {
				_ = tunnelHelper(ctx, map[string]any{"action": "tunnel_remove", "pack": pack, "remote_port": remotePort, "port_range_start": cfg.RuntimeTunnel.PortRangeStart, "port_range_end": cfg.RuntimeTunnel.PortRangeEnd})
			}
			return "runtime target persistence failed: " + err.Error()
		}
		return ""
	}
	ports := map[int]struct{}{}
	for _, target := range cfg.RuntimePackTargets {
		if strings.HasPrefix(target.ID, cfg.NodeID+"-speech-") {
			if parsed, err := url.Parse(target.Endpoint); err == nil {
				if port, err := strconv.Atoi(parsed.Port()); err == nil {
					ports[port] = struct{}{}
				}
			}
		}
	}
	if err := waitIdle(ctx, cfg, progress); err != nil {
		return err.Error()
	}
	oldTargets := append([]wsproto.AdapterAdvertisement(nil), cfg.RuntimePackTargets...)
	kept := cfg.RuntimePackTargets[:0]
	for _, target := range cfg.RuntimePackTargets {
		if !strings.HasPrefix(target.ID, cfg.NodeID+"-speech-") {
			kept = append(kept, target)
		}
	}
	cfg.RuntimePackTargets = kept
	if err := saveRuntimePackTargets(cfg); err != nil {
		cfg.RuntimePackTargets = oldTargets
		return "runtime target persistence failed: " + err.Error()
	}
	for port := range ports {
		if err := tunnelHelper(ctx, map[string]any{"action": "tunnel_remove", "pack": pack, "remote_port": port, "port_range_start": cfg.RuntimeTunnel.PortRangeStart, "port_range_end": cfg.RuntimeTunnel.PortRangeEnd}); err != nil {
			cfg.RuntimePackTargets = oldTargets
			_ = saveRuntimePackTargets(cfg)
			return err.Error()
		}
	}
	return ""
}

func integerResult(value any) (int, bool) {
	switch n := value.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), n == float64(int(n))
	}
	return 0, false
}

func buildSpeechPackTargets(nodeID string, localPort int, result map[string]any, modelsValue any) ([]wsproto.AdapterAdvertisement, error) {
	return buildSpeechPackTargetsWithVRAM(nodeID, localPort, result, modelsValue, runtimePackVRAM())
}

var runtimePackVRAM = speechAcceleratorVRAM
var runtimePackWaitIdle = waitForRuntimeRoutesIdle
var runtimePackTunnelHelper = executeRuntimeTunnelHelper

func buildSpeechPackTargetsWithVRAM(nodeID string, localPort int, result map[string]any, modelsValue any, vram map[int]int64) ([]wsproto.AdapterAdvertisement, error) {
	cuda, _ := result["cuda_devices"].(string)
	indices := []int{}
	for _, entry := range strings.Split(cuda, ",") {
		key, _, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if !ok || !strings.HasPrefix(key, "gpu") {
			continue
		}
		n, err := strconv.Atoi(strings.TrimPrefix(key, "gpu"))
		if err == nil && n >= 0 {
			indices = append(indices, n)
		}
	}
	if len(indices) == 0 {
		return nil, fmt.Errorf("speech pack reported no CUDA devices")
	}
	sort.Ints(indices)
	models := []string{}
	switch values := modelsValue.(type) {
	case []string:
		models = append(models, values...)
	case []any:
		for _, value := range values {
			if model, ok := value.(string); ok {
				models = append(models, model)
			}
		}
	}
	slots, ok := integerResult(result["default_slots"])
	if !ok || slots <= 0 {
		slots = 2
	}
	targets := make([]wsproto.AdapterAdvertisement, 0, len(indices))
	for _, index := range indices {
		if vram[index] <= 0 {
			return nil, fmt.Errorf("speech accelerator gpu%d VRAM capacity is unavailable", index)
		}
		targets = append(targets, wsproto.AdapterAdvertisement{ID: fmt.Sprintf("%s-speech-gpu%d", nodeID, index), Adapter: "speech", Endpoint: fmt.Sprintf("http://127.0.0.1:%d/gpu%d", localPort, index), AcceleratorIndex: index, Models: append([]string(nil), models...), Slots: slots, WorkloadClass: "speech", VRAMReserveMB: 1024, AcceleratorVRAMMB: vram[index]})
	}
	return targets, nil
}

func speechAcceleratorVRAM() map[int]int64 {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu=index,memory.total", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return nil
	}
	out := map[int]int64{}
	for _, line := range strings.Split(string(output), "\n") {
		fields := strings.Split(line, ",")
		if len(fields) != 2 {
			continue
		}
		i, e1 := strconv.Atoi(strings.TrimSpace(fields[0]))
		m, e2 := strconv.ParseInt(strings.TrimSpace(fields[1]), 10, 64)
		if e1 == nil && e2 == nil && i >= 0 && m > 0 {
			out[i] = m
		}
	}
	return out
}

func advertisedEndpoints(targets []wsproto.AdapterAdvertisement) []string {
	out := make([]string, 0, len(targets))
	for _, target := range targets {
		out = append(out, target.Endpoint)
	}
	return out
}
func configuredAdvertisedEndpoints(cfg *Config) []string {
	out := advertisedEndpoints(cfg.RuntimePackTargets)
	for _, server := range cfg.LlamaCPP.Servers {
		if server.PublicEndpoint != "" {
			out = append(out, server.PublicEndpoint)
		}
	}
	if cfg.ComfyUI.PublicEndpoint != "" {
		out = append(out, cfg.ComfyUI.PublicEndpoint)
	}
	return out
}
func hasPackTargets(cfg *Config, pack string) bool {
	prefix := cfg.NodeID + "-" + pack + "-"
	for _, target := range cfg.RuntimePackTargets {
		if strings.HasPrefix(target.ID, prefix) {
			return true
		}
	}
	return false
}
func existingPackPort(targets []wsproto.AdapterAdvertisement, nodeID, pack string) int {
	prefix := nodeID + "-" + pack + "-"
	for _, target := range targets {
		if strings.HasPrefix(target.ID, prefix) {
			parsed, err := url.Parse(target.Endpoint)
			if err == nil {
				port, _ := strconv.Atoi(parsed.Port())
				return port
			}
		}
	}
	return 0
}
func readTunnelUnit(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return string(data)
}

var runtimePackIdlePollInterval = 2 * time.Second

func waitForRuntimeRoutesIdle(ctx context.Context, cfg *Config, progress runtimePackProgressFunc) error {
	controller, err := url.Parse(cfg.ControllerURL)
	if err != nil {
		return fmt.Errorf("controller URL is invalid")
	}
	switch controller.Scheme {
	case "ws":
		controller.Scheme = "http"
	case "wss":
		controller.Scheme = "https"
	default:
		return fmt.Errorf("controller URL scheme is invalid")
	}
	controller.Path = "/node/runtime-routes-idle"
	controller.RawQuery = ""
	// the controller's private CA, as for the websocket: a default client
	// failed TLS on the self-signed controller and waited out its timeout
	client, clientErr := controllerHTTPClient(cfg, 5*time.Second)
	if clientErr != nil {
		return clientErr
	}
	deadline := time.NewTimer(time.Duration(cfg.RuntimeTunnel.IdleWaitSeconds) * time.Second)
	defer deadline.Stop()
	started := false
	failures := 0
	for {
		action := "check"
		if !started {
			action = "begin"
			started = true
		}
		body, _ := json.Marshal(map[string]string{"action": action})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, controller.String(), strings.NewReader(string(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
		resp, err := client.Do(req)
		if err != nil {
			// an unreachable or untrusted controller is an error, not "busy"
			failures++
			if failures >= 3 {
				return fmt.Errorf("controller idle check unreachable (%T)", err)
			}
		}
		if err == nil {
			var state struct {
				Idle bool `json:"idle"`
			}
			decodeErr := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&state)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK || decodeErr != nil {
				return fmt.Errorf("controller idle check failed")
			}
			if state.Idle {
				return nil
			}
		}
		if progress != nil {
			progress("waiting for idle", 0)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return fmt.Errorf("timed out waiting for node routes to become idle")
		case <-time.After(runtimePackIdlePollInterval):
		}
	}
}

func finishRuntimeRouteMaintenance(ctx context.Context, cfg *Config, advertisements []wsproto.AdapterAdvertisement) error {
	targets := map[string]string{}
	prefix := cfg.NodeID + "-speech-"
	for _, target := range advertisements {
		if strings.HasPrefix(target.ID, prefix) {
			targets[target.ID] = target.Endpoint
		}
	}
	controller, err := url.Parse(cfg.ControllerURL)
	if err != nil {
		return fmt.Errorf("controller URL is invalid")
	}
	if controller.Scheme == "ws" {
		controller.Scheme = "http"
	} else if controller.Scheme == "wss" {
		controller.Scheme = "https"
	}
	controller.Path = "/node/runtime-routes-idle"
	controller.RawQuery = ""
	// the controller's private CA, as for the websocket: a default client
	// failed TLS on the self-signed controller and waited out its timeout
	client, clientErr := controllerHTTPClient(cfg, 5*time.Second)
	if clientErr != nil {
		return clientErr
	}
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	for {
		body, _ := json.Marshal(map[string]any{"action": "finish", "targets": targets})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, controller.String(), strings.NewReader(string(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
		resp, requestErr := client.Do(req)
		if requestErr == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			if resp.StatusCode != http.StatusConflict {
				break
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			break
		case <-time.After(100 * time.Millisecond):
			continue
		}
		break
	}
	body, _ := json.Marshal(map[string]string{"action": "abort"})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, controller.String(), strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+cfg.Token)
	if resp, err := client.Do(req); err == nil {
		resp.Body.Close()
	}
	return fmt.Errorf("controller did not confirm the updated runtime routes")
}

func executeRuntimeTunnelHelper(ctx context.Context, request map[string]any) error {
	encoded, err := json.Marshal(request)
	if err != nil {
		return err
	}
	result, _, err := packHelperExchange(ctx, encoded, nil)
	if err != nil {
		return fmt.Errorf("runtime tunnel update failed: %v", err)
	}
	if ok, _ := result["ok"].(bool); !ok {
		return fmt.Errorf("runtime tunnel helper rejected route update")
	}
	return nil
}

func fetchAndStageRuntimePack(ctx context.Context, cfg *Config) error {
	u, err := url.Parse(cfg.ControllerURL)
	if err != nil {
		return fmt.Errorf("controller URL is invalid")
	}
	switch u.Scheme {
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	default:
		return fmt.Errorf("controller URL scheme is invalid")
	}
	u.Path = "/node/packs/bundle"
	u.RawQuery = ""
	// the controller's private CA, as for the websocket: the default trust
	// store rejected the self-signed controller and every install failed
	client, err := controllerHTTPClient(cfg, 2*time.Minute)
	if err != nil {
		return err
	}
	get := func(manifest bool) ([]byte, error) {
		requestURL := *u
		if manifest {
			requestURL.RawQuery = "manifest=1"
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, requestURL.String(), nil)
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
		resp, err := client.Do(req)
		if err != nil {
			// no URL in the message: the command result sanitizer would
			// replace it with "command failed"
			return nil, fmt.Errorf("controller unreachable or not trusted (%T)", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("bundle fetch failed with HTTP %d", resp.StatusCode)
		}
		return io.ReadAll(io.LimitReader(resp.Body, 1<<30))
	}
	archive, err := get(false)
	if err != nil {
		return fmt.Errorf("fetch pack bundle: %w", err)
	}
	manifestBytes, err := get(true)
	if err != nil {
		return fmt.Errorf("fetch pack manifest: %w", err)
	}
	manifest := strings.Fields(string(manifestBytes))
	if len(manifest) != 2 || len(manifest[0]) != sha256.Size*2 {
		return fmt.Errorf("pack manifest is invalid")
	}
	expected, err := hex.DecodeString(manifest[0])
	if err != nil {
		return fmt.Errorf("pack manifest digest is invalid")
	}
	actual := sha256.Sum256(archive)
	if err := verifyPackBundleDigest(actual[:], expected); err != nil {
		return fmt.Errorf("pack bundle sha256 mismatch")
	}
	// not /tmp: the agent runs with PrivateTmp, so the root helper could not
	// see files there; /var/lib/vram-governor is the agent's writable state dir
	staging := filepath.Join(filepath.Dir(cfg.CommandStatePath), "pack-staging")
	if !filepath.IsAbs(staging) {
		staging = "/var/lib/vram-governor/pack-staging"
	}
	if err := os.MkdirAll(staging, 0750); err != nil {
		return fmt.Errorf("create pack staging directory")
	}
	dir, err := os.MkdirTemp(staging, "bundle-")
	if err != nil {
		return fmt.Errorf("create pack staging directory: %w", err)
	}
	defer os.RemoveAll(dir)
	name := filepath.Base(manifest[1])
	if name == "." || name == string(filepath.Separator) || strings.ContainsAny(name, "\\/\r\n\x00") {
		return fmt.Errorf("pack manifest filename is invalid")
	}
	archivePath := filepath.Join(dir, name)
	manifestPath := archivePath + ".sha256"
	if err := os.WriteFile(archivePath, archive, 0600); err != nil {
		return fmt.Errorf("write downloaded pack bundle: %w", err)
	}
	if err := os.WriteFile(manifestPath, manifestBytes, 0600); err != nil {
		return fmt.Errorf("write downloaded pack manifest: %w", err)
	}
	request, _ := json.Marshal(map[string]any{"action": "stage", "tarball_path": archivePath, "manifest_path": manifestPath})
	return runPackStageHelper(ctx, request)
}

func verifyPackBundleDigest(actual, expected []byte) error {
	if len(actual) != sha256.Size || len(expected) != sha256.Size {
		return fmt.Errorf("invalid SHA-256 length")
	}
	if !strings.EqualFold(hex.EncodeToString(actual), hex.EncodeToString(expected)) {
		return fmt.Errorf("SHA-256 mismatch")
	}
	return nil
}

func runPackStageHelper(ctx context.Context, request []byte) error {
	result, last, err := packHelperExchange(ctx, request, nil)
	if err != nil {
		return fmt.Errorf("stage pack helper failed: %v", err)
	}
	if ok, _ := result["ok"].(bool); !ok {
		if last != "" && !strings.ContainsAny(last, "/\\") {
			return fmt.Errorf("stage pack helper rejected bundle: %s", last)
		}
		return fmt.Errorf("stage pack helper rejected bundle")
	}
	return nil
}

func lastPackLogLine(output string) string {
	lines := strings.Split(strings.TrimSpace(output), "\n")
	if len(lines) == 0 {
		return ""
	}
	line := strings.TrimSpace(lines[len(lines)-1])
	if len(line) > 512 {
		line = line[len(line)-512:]
	}
	return line
}

// packHelperSocket is served by vram-governor-pack-helper.socket: each
// connection runs the root-owned helper for one request. The agent itself
// keeps NoNewPrivileges and never uses sudo.
const packHelperSocket = "/run/vram-governor/pack-helper.sock"

// packHelperExchange sends one JSON request to the pack helper, passes every
// log line it prints to onLine, and returns the helper's JSON result (the
// line carrying "ok") and its last log line.
func packHelperExchange(ctx context.Context, request []byte, onLine func(string)) (map[string]any, string, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", packHelperSocket)
	if err != nil {
		return nil, "", fmt.Errorf("pack helper socket is unavailable")
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stop:
		}
	}()
	if _, err := conn.Write(request); err != nil {
		return nil, "", fmt.Errorf("pack helper request could not be sent")
	}
	if unix, ok := conn.(*net.UnixConn); ok {
		_ = unix.CloseWrite() // the helper reads the request until EOF
	}
	var result map[string]any
	last := ""
	scanner := bufio.NewScanner(io.LimitReader(conn, 4<<20))
	scanner.Buffer(make([]byte, 4096), 64<<10)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "{") {
			var candidate map[string]any
			if json.Unmarshal([]byte(line), &candidate) == nil {
				if _, has := candidate["ok"]; has {
					result = candidate
					continue
				}
			}
		}
		if len(line) > 1024 {
			line = line[:1024]
		}
		last = line
		if onLine != nil {
			onLine(line)
		}
	}
	if result == nil {
		return nil, last, fmt.Errorf("pack helper returned no result")
	}
	return result, last, nil
}
