package nodeagent

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/wsproto"
)

// processVRAMSampler never waits for a collector. Only one scan can be in flight,
// even if a driver or procfs read ignores cancellation.
type processVRAMSampler struct {
	mu    sync.Mutex
	busy  bool
	last  []wsproto.RuntimeVRAMObservation
	query func(context.Context, []wsproto.AcceleratorTelemetry) ([]wsproto.RuntimeVRAMObservation, error)
}

func (s *processVRAMSampler) sample(ctx context.Context, cadence time.Duration, cards []wsproto.AcceleratorTelemetry) []wsproto.RuntimeVRAMObservation {
	s.mu.Lock()
	defer s.mu.Unlock()
	last := append([]wsproto.RuntimeVRAMObservation{}, s.last...)
	if s.busy || ctx.Err() != nil || cadence <= 0 {
		return last
	}
	s.busy = true
	cards = append([]wsproto.AcceleratorTelemetry(nil), cards...)
	go func() {
		bounded, cancel := context.WithTimeout(ctx, cadence)
		defer cancel()
		rows, err := s.query(bounded, cards)
		s.mu.Lock()
		defer s.mu.Unlock()
		if err == nil && bounded.Err() == nil {
			s.last = rows
		}
		s.busy = false
	}()
	return last
}

type processOwner struct{ target, model string }
type processVRAMCollector struct {
	cfg               *Config
	instances         *instanceManager
	procRoot, drmRoot string
	command           func(context.Context, ...string) ([]byte, error)
}

func newProcessVRAMSampler(cfg *Config, instances *instanceManager) *processVRAMSampler {
	c := &processVRAMCollector{cfg: cfg, instances: instances, procRoot: "/proc", drmRoot: "/sys/class/drm",
		command: func(ctx context.Context, args ...string) ([]byte, error) {
			return exec.CommandContext(ctx, "nvidia-smi", args...).Output()
		}}
	return &processVRAMSampler{query: c.collect}
}
func (c *processVRAMCollector) collect(ctx context.Context, cards []wsproto.AcceleratorTelemetry) ([]wsproto.RuntimeVRAMObservation, error) {
	at := time.Now().UTC()
	pci := map[string]string{}
	amdPCI := map[string]string{}
	nvidia, amd := false, false
	for _, card := range cards {
		if card.PCIBusID != "" {
			pci[normalizePCIBusID(card.PCIBusID)] = fmt.Sprintf("%s-gpu%d", c.cfg.NodeID, card.Index)
		}
		if card.Vendor == "amd" && card.PCIBusID != "" {
			amdPCI[normalizePCIBusID(card.PCIBusID)] = fmt.Sprintf("%s-gpu%d", c.cfg.NodeID, card.Index)
		}
		nvidia = nvidia || card.Vendor == "nvidia"
		amd = amd || card.Vendor == "amd"
	}
	rows := []wsproto.RuntimeVRAMObservation{}
	if nvidia {
		// Join UUID -> PCI -> stable agent index, never nvidia-smi enumeration order.
		inventory, err := c.command(ctx, "--query-gpu=uuid,pci.bus_id", "--format=csv,noheader,nounits")
		if err != nil {
			return nil, err
		}
		mapping, err := processGPUUUIDs(string(inventory), pci)
		if err != nil {
			return nil, err
		}
		raw, err := c.command(ctx, "--query-compute-apps=gpu_uuid,pid,used_memory", "--format=csv,noheader,nounits")
		if err != nil {
			return nil, err
		}
		rows, err = parseProcessNvidiaCSV(string(raw), mapping, at)
		if err != nil {
			return nil, err
		}
		c.translateHostPIDs(rows)
	}
	if amd {
		more, err := c.amdProcesses(ctx, amdPCI, at)
		if err != nil {
			return nil, err
		}
		rows = append(rows, more...)
	}
	owners, err := c.instanceOwners()
	if err != nil {
		return nil, err
	}
	units := map[string]string{}
	for _, runtime := range c.cfg.RuntimeTargets {
		if runtime.Unit != "" && runtime.AcceleratorID != "" {
			units[runtime.Unit+"@"+runtime.AcceleratorID] = runtime.TargetID
		} else if runtime.Unit != "" {
			units[runtime.Unit] = runtime.TargetID
		}
	}
	for _, server := range c.cfg.LlamaCPP.Servers {
		if server.JournalUnit != "" {
			units[server.JournalUnit] = c.routerTarget(server)
		}
	}
	for i := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rows[i].Yielding = c.yielding(rows[i].PID)
		owner := c.owner(rows[i].PID, rows[i].AcceleratorID, units, owners)
		rows[i].TargetID, rows[i].Model = owner.target, owner.model
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].PID != rows[j].PID {
			return rows[i].PID < rows[j].PID
		}
		return rows[i].AcceleratorID < rows[j].AcceleratorID
	})
	return rows, ctx.Err()
}

func (c *processVRAMCollector) yielding(pid int) bool {
	if c.cfg == nil || pid <= 0 || len(c.cfg.YieldingGPUUnits) == 0 {
		return false
	}
	raw, err := os.ReadFile(filepath.Join(c.procRoot, strconv.Itoa(pid), "cgroup"))
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.SplitN(line, ":", 3)
		if len(fields) != 3 {
			continue
		}
		for _, unit := range strings.Split(fields[2], "/") {
			for _, pattern := range c.cfg.YieldingGPUUnits {
				if matched, err := path.Match(pattern, unit); err == nil && matched {
					return true
				}
			}
		}
	}
	return false
}
func processGPUUUIDs(raw string, pci map[string]string) (map[string]string, error) {
	rows, err := csv.NewReader(strings.NewReader(raw)).ReadAll()
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, row := range rows {
		if len(row) != 2 {
			return nil, fmt.Errorf("invalid GPU UUID inventory")
		}
		id := pci[normalizePCIBusID(row[1])]
		if id == "" {
			return nil, fmt.Errorf("GPU UUID has no stable accelerator mapping")
		}
		out[strings.TrimSpace(row[0])] = id
	}
	return out, nil
}
func parseProcessNvidiaCSV(raw string, mapping map[string]string, at time.Time) ([]wsproto.RuntimeVRAMObservation, error) {
	records, err := csv.NewReader(strings.NewReader(raw)).ReadAll()
	if err != nil {
		return nil, err
	}
	rows := []wsproto.RuntimeVRAMObservation{}
	for _, record := range records {
		if len(record) != 3 {
			return nil, fmt.Errorf("invalid NVIDIA process row")
		}
		accelerator := mapping[strings.TrimSpace(record[0])]
		pid, pe := strconv.Atoi(strings.TrimSpace(record[1]))
		used, me := strconv.ParseInt(strings.TrimSpace(record[2]), 10, 64)
		if accelerator == "" || pe != nil || pid <= 0 || me != nil || used < 0 {
			return nil, fmt.Errorf("invalid NVIDIA process allocation")
		}
		rows = append(rows, wsproto.RuntimeVRAMObservation{AcceleratorID: accelerator, PID: pid, VRAMUsedMB: used, SampledAt: at})
	}
	return rows, nil
}

type processDRMInfo struct {
	pci, client string
	bytes       int64
	present     bool
}

func parseProcessFDInfo(raw string) (processDRMInfo, error) {
	var info processDRMInfo
	for _, line := range strings.Split(raw, "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		switch key {
		case "drm-pdev":
			info.pci = normalizePCIBusID(value)
		case "drm-client-id":
			info.client = value
		case "drm-memory-vram":
			fields := strings.Fields(value)
			if len(fields) != 2 {
				return info, fmt.Errorf("invalid DRM VRAM counter")
			}
			n, err := strconv.ParseInt(fields[0], 10, 64)
			if err != nil || n < 0 {
				return info, fmt.Errorf("invalid DRM VRAM counter")
			}
			var scale int64
			switch fields[1] {
			case "B":
				scale = 1
			case "KiB", "kB":
				scale = 1024
			case "MiB":
				scale = mib
			case "GiB":
				scale = 1024 * mib
			default:
				return info, fmt.Errorf("unknown DRM VRAM unit")
			}
			if n > math.MaxInt64/scale {
				return info, fmt.Errorf("DRM VRAM counter overflow")
			}
			info.bytes, info.present = n*scale, true
		}
	}
	return info, nil
}
func (c *processVRAMCollector) amdProcesses(ctx context.Context, pci map[string]string, at time.Time) ([]wsproto.RuntimeVRAMObservation, error) {
	entries, err := os.ReadDir(c.procRoot)
	if err != nil {
		return nil, err
	}
	rows := []wsproto.RuntimeVRAMObservation{}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 {
			continue
		}
		base := filepath.Join(c.procRoot, entry.Name())
		fds, err := os.ReadDir(filepath.Join(base, "fdinfo"))
		if err != nil {
			// Processes of other users are not readable by the unprivileged agent;
			// skip them instead of failing the whole sample (NVIDIA rows included).
			if os.IsNotExist(err) || os.IsPermission(err) {
				continue
			}
			return nil, err
		}
		totals := map[string]int64{}
		seen := map[string]bool{}
		for _, fd := range fds {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			raw, err := os.ReadFile(filepath.Join(base, "fdinfo", fd.Name()))
			if err != nil {
				if os.IsNotExist(err) || os.IsPermission(err) {
					continue
				}
				return nil, err
			}
			info, err := parseProcessFDInfo(string(raw))
			if err != nil {
				// One malformed fd entry must not discard every other process.
				continue
			}
			if !info.present {
				continue
			}
			if info.pci == "" {
				link, err := os.Readlink(filepath.Join(base, "fd", fd.Name()))
				if err != nil {
					continue
				}
				node := filepath.Base(link)
				if !strings.HasPrefix(node, "renderD") && !strings.HasPrefix(node, "card") {
					continue
				}
				info.pci = normalizePCIBusID(amdPCIBusID(filepath.Join(c.drmRoot, node, "device")))
			}
			id := pci[info.pci]
			if id == "" {
				continue
			}
			// dup() and inherited descriptors expose the same DRM client counters.
			key := info.pci + ":" + info.client
			if info.client != "" && seen[key] {
				continue
			}
			seen[key] = true
			if info.bytes > math.MaxInt64-totals[id] {
				return nil, fmt.Errorf("DRM VRAM sum overflow")
			}
			totals[id] += info.bytes
		}
		for id, bytes := range totals {
			rows = append(rows, wsproto.RuntimeVRAMObservation{PID: pid, AcceleratorID: id, VRAMUsedMB: bytes / mib, SampledAt: at})
		}
	}
	return rows, nil
}
func (c *processVRAMCollector) routerTarget(server LlamaCPPServerConfig) string {
	id := server.ID
	if id == "" {
		return fmt.Sprintf("%s-llamacpp-%d", c.cfg.NodeID, server.AcceleratorIndex)
	}
	if strings.HasPrefix(id, c.cfg.NodeID+"-") {
		return id
	}
	return canonicalTargetID(c.cfg.NodeID, id)
}
func (c *processVRAMCollector) instanceOwners() (map[int]processOwner, error) {
	out := map[int]processOwner{}
	if c.instances == nil {
		return out, nil
	}
	// Mutations can hold this lock through process startup/exit.
	if !c.instances.mu.TryLock() {
		return nil, errors.New("instance ownership busy")
	}
	defer c.instances.mu.Unlock()
	for _, entry := range c.instances.entries {
		if entry.PID <= 0 || entry.State == "stopped" || entry.State == "failed" {
			continue
		}
		// Guard persisted ownership records against PID reuse.
		if !c.instances.live(entry) {
			continue
		}
		out[entry.PID] = processOwner{c.cfg.NodeID + "-inst-" + entry.ID, entry.Spec.ModelID}
	}
	return out, nil
}
func (c *processVRAMCollector) owner(pid int, accelerator string, units map[string]string, instances map[int]processOwner) processOwner {
	seen := map[int]bool{}
	model := ""
	for pid > 0 && !seen[pid] {
		seen[pid] = true
		base := filepath.Join(c.procRoot, strconv.Itoa(pid))
		raw, _ := os.ReadFile(filepath.Join(base, "cmdline"))
		args := strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
		values := capabilityArgs(args)
		if model == "" {
			model = values["alias"]
			if model == "" {
				model = values["a"]
			}
			if model == "" {
				model = values["model"]
			}
		}
		if instance, ok := instances[pid]; ok {
			if instance.model == "" {
				instance.model = model
			}
			return instance
		}
		cg, _ := os.ReadFile(filepath.Join(base, "cgroup"))
		for _, line := range strings.Split(string(cg), "\n") {
			fields := strings.SplitN(line, ":", 3)
			if len(fields) != 3 {
				continue
			}
			parts := strings.Split(fields[2], "/")
			for i := len(parts) - 1; i >= 0; i-- {
				target := units[parts[i]+"@"+accelerator]
				if target == "" {
					target = units[parts[i]]
				}
				if target != "" {
					return processOwner{target, c.modelAlias(target, model)}
				}
			}
		}
		// Older configs can identify a router by its configured listening port.
		for _, server := range c.cfg.LlamaCPP.Servers {
			if server.JournalUnit != "" || len(args) == 0 || !strings.Contains(filepath.Base(args[0]), "llama-server") {
				continue
			}
			u, err := url.Parse(server.Endpoint)
			if err == nil && u.Port() != "" && values["port"] == u.Port() {
				target := c.routerTarget(server)
				return processOwner{target, c.modelAlias(target, model)}
			}
		}
		status, _ := os.ReadFile(filepath.Join(base, "status"))
		parent := 0
		for _, line := range strings.Split(string(status), "\n") {
			if value, ok := strings.CutPrefix(line, "PPid:"); ok {
				parent, _ = strconv.Atoi(strings.TrimSpace(value))
				break
			}
		}
		pid = parent
	}
	return processOwner{model: model}
}
func (c *processVRAMCollector) modelAlias(target, model string) string {
	for _, server := range c.cfg.LlamaCPP.Servers {
		if c.routerTarget(server) != target {
			continue
		}
		for alias, path := range server.ModelPaths {
			if path == model {
				return alias
			}
		}
	}
	return model
}

// hostPIDMap is the host exporter's output: inside an LXC container nvidia-smi
// reports host-namespace PIDs that do not exist in this /proc.
type hostPIDMap struct {
	Updated time.Time `json:"updated"`
	PIDs    []struct {
		HostPID int `json:"host_pid"`
		NSPID   int `json:"ns_pid"`
	} `json:"pids"`
}

// translateHostPIDs rewrites PIDs absent from this /proc through the host map.
// A PID that already exists here is left alone; a missing or unreadable map
// leaves rows unchanged (attribution then falls back to unattributed).
func (c *processVRAMCollector) translateHostPIDs(rows []wsproto.RuntimeVRAMObservation) {
	if c.cfg == nil || c.cfg.HostPIDMapPath == "" {
		return
	}
	raw, err := os.ReadFile(c.cfg.HostPIDMapPath)
	if err != nil {
		return
	}
	var m hostPIDMap
	if json.Unmarshal(raw, &m) != nil {
		return
	}
	byHost := make(map[int]int, len(m.PIDs))
	for _, p := range m.PIDs {
		if p.HostPID > 0 && p.NSPID > 0 {
			byHost[p.HostPID] = p.NSPID
		}
	}
	for i := range rows {
		if _, err := os.Stat(filepath.Join(c.procRoot, strconv.Itoa(rows[i].PID))); err == nil {
			continue
		}
		if ns, ok := byHost[rows[i].PID]; ok {
			rows[i].PID = ns
		}
	}
}
