package nodeagent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/wsproto"
)

// QueryGPUTelemetry shells out to nvidia-smi and parses per-GPU telemetry.
// Handles zero or multiple GPUs generically. Returns an empty (non-nil)
// slice, not an error, if nvidia-smi is missing or returns no rows — a node
// agent running on a GPU-less box should still be able to register and
// heartbeat (architecture.md never requires every node to have a GPU).
func QueryGPUTelemetry(ctx context.Context) ([]wsproto.AcceleratorTelemetry, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, "nvidia-smi",
		"--query-gpu=index,name,memory.total,memory.used,memory.free,utilization.gpu,temperature.gpu,driver_version,power.draw,power.limit,fan.speed,clocks.gr,clocks.mem,pcie.link.gen.current,pcie.link.width.current,pstate,pci.bus_id,uuid",
		"--format=csv,noheader,nounits",
	)
	var out, errBuf bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errBuf
	nvidiaErr := cmd.Run()
	if nvidiaErr == nil {
		rows, err := parseNvidiaSMICSV(out.String())
		if err != nil || len(rows) > 0 {
			if err == nil {
				// A mixed node (RTX 4070 SUPER + RX 6900 XT on CT200) splits
				// models across both; report the AMD cards too, numbered after
				// the NVIDIA ones so accelerator ids stay unique.
				if amd, amdErr := queryAMDGPUTelemetry(ctx, "/sys/class/drm"); amdErr == nil {
					amd = withoutReportedCards(rows, amd)
					for i := range amd {
						amd[i].Index = len(rows) + i
					}
					rows = append(rows, amd...)
				}
				assignStableIndexes(rows, gpuIndexFile)
			}
			return rows, err
		}
	}
	// AMD-only nodes have no nvidia-smi. Read the documented amdgpu sysfs
	// counters rather than treating the machine as GPU-less.
	amd, amdErr := queryAMDGPUTelemetry(ctx, "/sys/class/drm")
	if amdErr == nil && len(amd) > 0 {
		assignStableIndexes(amd, gpuIndexFile)
		return amd, nil
	}
	if nvidiaErr != nil && !errors.Is(nvidiaErr, exec.ErrNotFound) {
		return nil, fmt.Errorf("nvidia-smi: %w (stderr: %s)", nvidiaErr, strings.TrimSpace(errBuf.String()))
	}
	return amd, amdErr
}

// parseNvidiaSMICSV keeps every card whose row parses. One card in a bad
// state (a Quadro RTX 6000 whose GSP firmware failed to boot answered
// "[GPU requires reset]" for temperature) made the whole query fail, so the
// node advertised no GPUs at all and onboarding could not start (2026-11-09).
// It fails only when no row is usable.
func parseNvidiaSMICSV(csv string) ([]wsproto.AcceleratorTelemetry, error) {
	lines := strings.Split(strings.TrimSpace(csv), "\n")
	result := make([]wsproto.AcceleratorTelemetry, 0, len(lines))
	var skipped []string
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		row, err := parseNvidiaSMIRow(line)
		if err != nil {
			skipped = append(skipped, err.Error())
			continue
		}
		result = append(result, row)
	}
	noteSkippedGPURows(skipped)
	if len(result) == 0 && len(skipped) > 0 {
		return result, fmt.Errorf("no usable nvidia-smi row: %s", strings.Join(skipped, "; "))
	}
	return result, nil
}

// noteSkippedGPURows logs unusable cards once per change, not every sample.
var skippedGPURows struct {
	sync.Mutex
	last string
}

func noteSkippedGPURows(skipped []string) {
	text := strings.Join(skipped, "; ")
	skippedGPURows.Lock()
	changed := text != skippedGPURows.last
	skippedGPURows.last = text
	skippedGPURows.Unlock()
	if changed && text != "" {
		slog.Warn("gpu left out of telemetry (unusable nvidia-smi row)", "rows", text)
	}
}

func parseNvidiaSMIRow(line string) (wsproto.AcceleratorTelemetry, error) {
	fields := strings.Split(line, ",")
	if len(fields) != 7 && len(fields) != 16 && len(fields) != 17 && len(fields) != 18 {
		return wsproto.AcceleratorTelemetry{}, fmt.Errorf("unexpected nvidia-smi csv row (%d fields): %q", len(fields), line)
	}
	for i := range fields {
		fields[i] = strings.TrimSpace(fields[i])
	}
	idx, err := strconv.Atoi(fields[0])
	if err != nil {
		return wsproto.AcceleratorTelemetry{}, fmt.Errorf("parse index: %w", err)
	}
	total, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil {
		return wsproto.AcceleratorTelemetry{}, fmt.Errorf("parse memory.total: %w", err)
	}
	used, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil {
		return wsproto.AcceleratorTelemetry{}, fmt.Errorf("parse memory.used: %w", err)
	}
	free, err := strconv.ParseInt(fields[4], 10, 64)
	if err != nil {
		return wsproto.AcceleratorTelemetry{}, fmt.Errorf("parse memory.free: %w", err)
	}
	util, err := strconv.ParseFloat(fields[5], 64)
	if err != nil {
		return wsproto.AcceleratorTelemetry{}, fmt.Errorf("parse utilization.gpu: %w", err)
	}
	temp, err := strconv.ParseFloat(fields[6], 64)
	if err != nil {
		return wsproto.AcceleratorTelemetry{}, fmt.Errorf("parse temperature.gpu: %w", err)
	}
	row := wsproto.AcceleratorTelemetry{
		Index:          idx,
		Name:           fields[1],
		Vendor:         "nvidia",
		MemoryKind:     "dedicated",
		VRAMTotalMB:    total,
		VRAMUsedMB:     used,
		VRAMFreeMB:     free,
		UtilizationPct: util,
		TemperatureC:   temp,
	}
	if len(fields) >= 16 {
		row.Driver = fields[7]
		row.PowerDrawW = optionalFloat(fields[8])
		row.PowerLimitW = optionalFloat(fields[9])
		row.FanSpeedPct = optionalFloat(fields[10])
		row.GraphicsClockMHz = optionalFloat(fields[11])
		row.MemoryClockMHz = optionalFloat(fields[12])
		row.PCIeGeneration = int(optionalFloat(fields[13]))
		row.PCIeWidth = int(optionalFloat(fields[14]))
		row.PerformanceState = fields[15]
	}
	if len(fields) >= 17 {
		row.PCIBusID = normalizePCIBusID(fields[16])
	}
	if len(fields) == 18 {
		row.GPUUUID = fields[17]
	}
	return row, nil
}

func optionalFloat(value string) float64 {
	parsed, _ := strconv.ParseFloat(strings.TrimSpace(value), 64)
	return parsed
}

// withoutReportedCards drops amdgpu cards the nvidia-smi query already
// listed: the same PCI address, or an nvidia-smi stand-in that reports an AMD
// card (the 780M node advertised its one iGPU twice, doubling fleet VRAM).
// The nvidia-smi row is kept because targets may already be bound to its id.
func withoutReportedCards(reported, amd []wsproto.AcceleratorTelemetry) []wsproto.AcceleratorTelemetry {
	buses := map[string]bool{}
	standIns := 0
	for _, row := range reported {
		if row.PCIBusID != "" {
			buses[strings.ToLower(row.PCIBusID)] = true
		}
		name := strings.ToLower(row.Name)
		if strings.Contains(name, "radeon") || strings.HasPrefix(name, "amd ") {
			standIns++
		}
	}
	out := make([]wsproto.AcceleratorTelemetry, 0, len(amd))
	for _, card := range amd {
		if card.PCIBusID != "" && buses[strings.ToLower(card.PCIBusID)] {
			continue
		}
		if standIns > 0 {
			standIns--
			continue
		}
		out = append(out, card)
	}
	return out
}
