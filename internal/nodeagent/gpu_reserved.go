package nodeagent

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"

	"vram-governor/internal/wsproto"
)

type gpuReservation struct {
	ID  string `json:"id"`
	Use string `json:"use"`
}

var reservedGPUID = regexp.MustCompile(`^(GPU-[^\s]+|[0-9a-fA-F]{4,8}:[0-9a-fA-F]{2}:[0-9a-fA-F]{2}\.[0-7])$`)

// filterReservedAccelerators runs every telemetry cycle so fixing or changing
// the reservation file takes effect without restarting the agent.
func filterReservedAccelerators(rows []wsproto.AcceleratorTelemetry, path string) ([]wsproto.AcceleratorTelemetry, string, error) {
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		return rows, "", nil
	} else if err != nil {
		return nil, "invalid:" + err.Error(), fmt.Errorf("stat %s: %w", path, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, "invalid:" + err.Error(), fmt.Errorf("read %s: %w", path, err)
	}
	var entries []gpuReservation
	if err := json.Unmarshal(data, &entries); err != nil {
		return nil, "invalid:" + err.Error(), fmt.Errorf("parse %s: %w", path, err)
	}
	reserved := map[string]bool{}
	for _, entry := range entries {
		id := strings.TrimSpace(entry.ID)
		if !reservedGPUID.MatchString(id) || strings.TrimSpace(entry.Use) == "" {
			return nil, "invalid:entry", fmt.Errorf("invalid reservation entry in %s", path)
		}
		if !strings.HasPrefix(id, "GPU-") {
			id = normalizePCIBusID(id)
		}
		reserved[id] = true
	}
	keys := make([]string, 0, len(reserved))
	for id := range reserved {
		keys = append(keys, id)
	}
	sort.Strings(keys)
	state := strings.Join(keys, ",")
	out := make([]wsproto.AcceleratorTelemetry, 0, len(rows))
	for _, row := range rows {
		if reserved[nvidiaUUIDKey(row.GPUUUID)] || reserved[normalizePCIBusID(row.PCIBusID)] {
			continue
		}
		out = append(out, row)
	}
	return out, state, nil
}
