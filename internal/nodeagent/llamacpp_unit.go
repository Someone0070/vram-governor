package nodeagent

import (
	"context"
	"fmt"
	"log/slog"
	"os/exec"
	"sort"
	"strings"
	"sync"

	"vram-governor/internal/wsproto"
)

type llamaUnitState struct {
	loadState   string
	fileState   string
	activeState string
	enabled     bool
	active      bool
}

func (s llamaUnitState) name() string {
	if s.loadState == "not-found" {
		return "absent"
	}
	if !s.enabled {
		return "disabled"
	}
	if !s.active {
		return "inactive"
	}
	return "enabled-active"
}

func parseLlamaUnitState(properties string) llamaUnitState {
	values := map[string]string{}
	for _, line := range strings.Split(properties, "\n") {
		key, value, ok := strings.Cut(strings.TrimSpace(line), "=")
		if ok {
			values[key] = value
		}
	}
	fileState, activeState, loadState := values["UnitFileState"], values["ActiveState"], values["LoadState"]
	enabled := fileState == "enabled" || fileState == "enabled-runtime"
	// activating (ExecStartPre placement runs on every start) and reloading
	// count as running: only a stopped, failed or missing unit is disabled,
	// or every router restart would advertise the route as gone
	running := activeState == "active" || activeState == "activating" || activeState == "reloading"
	return llamaUnitState{loadState: loadState, fileState: fileState, activeState: activeState,
		enabled: enabled, active: running && loadState != "not-found"}
}

func observeLlamaUnit(ctx context.Context, unit string) (llamaUnitState, error) {
	cmd := exec.CommandContext(ctx, "systemctl", "show", unit, "--property=LoadState", "--property=UnitFileState", "--property=ActiveState")
	output, err := cmd.Output()
	if err != nil {
		return llamaUnitState{}, fmt.Errorf("systemctl show %s: %w", unit, err)
	}
	return parseLlamaUnitState(string(output)), nil
}

var llamaUnitLogState = struct {
	sync.Mutex
	states map[string]string
}{states: map[string]string{}}

func logLlamaUnitState(log *slog.Logger, serverIndex int, unit, state string) {
	llamaUnitLogState.Lock()
	changed := llamaUnitLogState.states[unit] != state
	llamaUnitLogState.states[unit] = state
	llamaUnitLogState.Unlock()
	if changed {
		log.Info("llama.cpp discovery skipped for systemd unit", "server_index", serverIndex, "unit", unit, "state", state)
	}
}

func disabledLlamaAdvertisement(nodeID string, server LlamaCPPServerConfig) wsproto.AdapterAdvertisement {
	id := server.ID
	if id == "" {
		id = fmt.Sprintf("%s-llamacpp-%d", nodeID, server.AcceleratorIndex)
	}
	endpoint := server.PublicEndpoint
	if endpoint == "" {
		endpoint = server.Endpoint
	}
	return wsproto.AdapterAdvertisement{ID: id, Adapter: "llamacpp", Endpoint: endpoint,
		AcceleratorIndex: server.AcceleratorIndex, CompanionAcceleratorIndexes: append([]int(nil), server.CompanionAcceleratorIndexes...),
		Models: sortedModelPathKeys(server.ModelPaths), Disabled: true}
}

func sortedModelPathKeys(paths map[string]string) []string {
	keys := make([]string, 0, len(paths))
	for model := range paths {
		keys = append(keys, model)
	}
	sort.Strings(keys)
	return keys
}
