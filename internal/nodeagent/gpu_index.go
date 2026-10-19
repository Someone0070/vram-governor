package nodeagent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"vram-governor/internal/wsproto"
)

// GPU numbering must not move when a card is added: routes, leases and
// calibration on the controller are keyed by the agent's index (gpu0,
// gpu1...). nvidia-smi numbers cards in PCI bus order, so a new card in an
// earlier slot renumbered every card after it (an RTX 2080 Ti at 06:00.0
// became gpu0 and pushed the RTX 4070 at 07:00.0 to gpu1). Each card keeps
// the index first given to its PCI address; new cards take the lowest free
// index. The table lives in gpuIndexFile.

var (
	gpuIndexFile = envOr("VG_GPU_INDEX_FILE", "/var/lib/vram-governor/gpu-index.json")
	gpuIndexMu   sync.Mutex
)

func envOr(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

// normalizePCIBusID turns nvidia-smi's 00000000:06:00.0 into 0000:06:00.0.
func normalizePCIBusID(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	domain, rest, ok := strings.Cut(value, ":")
	if !ok {
		return value
	}
	if parsed, err := strconv.ParseUint(domain, 16, 32); err == nil {
		domain = fmt.Sprintf("%04x", parsed)
	}
	return domain + ":" + rest
}

// assignStableIndexes rewrites rows' Index from the table at path, adding new
// cards, and sorts rows by it. Rows without a PCI address keep their index.
func assignStableIndexes(rows []wsproto.AcceleratorTelemetry, path string) {
	if path == "" || len(rows) == 0 {
		return
	}
	gpuIndexMu.Lock()
	defer gpuIndexMu.Unlock()
	table := map[string]int{}
	if data, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(data, &table)
	}
	used := map[int]bool{}
	for _, index := range table {
		used[index] = true
	}
	changed := false
	for i := range rows {
		key := rows[i].PCIBusID
		if key == "" {
			continue
		}
		if index, known := table[key]; known {
			rows[i].Index = index
			continue
		}
		next := 0
		for used[next] {
			next++
		}
		table[key], used[next], rows[i].Index, changed = next, true, next, true
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Index < rows[j].Index })
	if !changed {
		return
	}
	data, _ := json.MarshalIndent(table, "", "  ")
	_ = os.MkdirAll(filepath.Dir(path), 0o755)
	tmp := path + ".tmp"
	if os.WriteFile(tmp, append(data, '\n'), 0o644) == nil {
		_ = os.Rename(tmp, path)
	}
}
