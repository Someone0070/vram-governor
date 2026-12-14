package nodeagent

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"vram-governor/internal/wsproto"
)

const mib = 1024 * 1024

var (
	amdVulkanMu    sync.Mutex
	amdVulkanNames map[string]amdVulkanName
	amdNameCache   sync.Map
)

type amdVulkanName struct {
	display string
	detail  string
}

// queryAMDGPUTelemetry reads Linux amdgpu sysfs counters. VRAM figures are
// driver-reported bytes; on an APU they share physical RAM with the host.
func queryAMDGPUTelemetry(ctx context.Context, drmRoot string) ([]wsproto.AcceleratorTelemetry, error) {
	cards, err := filepath.Glob(filepath.Join(drmRoot, "card[0-9]*"))
	if err != nil {
		return nil, err
	}
	rows := []wsproto.AcceleratorTelemetry{}
	for _, card := range cards {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		index, err := strconv.Atoi(strings.TrimPrefix(filepath.Base(card), "card"))
		if err != nil {
			continue
		} // Ignore card0-HDMI-A-1 and other connector paths.
		device := filepath.Join(card, "device")
		vendor, err := readSysfsString(filepath.Join(device, "vendor"))
		if err != nil || !strings.EqualFold(vendor, "0x1002") {
			continue
		}
		total, err := readSysfsInt(filepath.Join(device, "mem_info_vram_total"))
		if err != nil {
			return nil, fmt.Errorf("amdgpu card%d total memory: %w", index, err)
		}
		used, err := readSysfsInt(filepath.Join(device, "mem_info_vram_used"))
		if err != nil {
			return nil, fmt.Errorf("amdgpu card%d used memory: %w", index, err)
		}
		if total <= 0 || used < 0 {
			return nil, fmt.Errorf("amdgpu card%d reported invalid memory counters", index)
		}
		if used > total {
			used = total
		} // Counters can race while the driver updates them.
		pciID, _ := readSysfsString(filepath.Join(device, "device"))
		name, _ := readSysfsString(filepath.Join(device, "product_name"))
		if name == "" {
			name = amdCardMarketingName(ctx, device, pciID)
		}
		kind := "driver_vram"
		if strings.EqualFold(pciID, "0x1900") {
			kind = "unified"
		} // Phoenix3 APU.
		row := wsproto.AcceleratorTelemetry{
			Index: index, Name: name, Vendor: "amd", MemoryKind: kind, Driver: "amdgpu", PCIBusID: amdPCIBusID(device),
			VRAMTotalMB: total / mib, VRAMUsedMB: used / mib, VRAMFreeMB: (total - used) / mib,
		}
		if busy, err := readSysfsInt(filepath.Join(device, "gpu_busy_percent")); err == nil && busy >= 0 && busy <= 100 {
			row.UtilizationPct = float64(busy)
		}
		hwmons, _ := filepath.Glob(filepath.Join(device, "hwmon", "hwmon*"))
		for _, hwmon := range hwmons {
			label, _ := readSysfsString(filepath.Join(hwmon, "name"))
			if label != "amdgpu" {
				continue
			}
			if milliC, err := readSysfsInt(filepath.Join(hwmon, "temp1_input")); err == nil {
				row.TemperatureC = float64(milliC) / 1000
			}
			if microW, err := readSysfsInt(filepath.Join(hwmon, "power1_average")); err == nil {
				row.PowerDrawW = float64(microW) / 1e6
			}
			if hz, err := readSysfsInt(filepath.Join(hwmon, "freq1_input")); err == nil {
				row.GraphicsClockMHz = float64(hz) / 1e6
			}
			break
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func readSysfsString(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

func readSysfsInt(path string) (int64, error) {
	value, err := readSysfsString(path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(value, 10, 64)
}

// amdCardMarketingName names cards whose driver exposes no product_name
// (desktop Navi boards report only the PCI id). Sources, best first: the
// Vulkan device at the same PCI address, lspci, pci.ids; the raw PCI id is the
// last resort. Only real names are cached, so a source that was missing at
// startup (vulkaninfo not yet installed, a timeout) is retried later.
func amdCardMarketingName(ctx context.Context, device, pciID string) string {
	pci := amdPCIBusID(device)
	if pci != "" {
		if value, ok := amdNameCache.Load(pci); ok {
			return value.(string)
		}
	}
	name := ""
	if pci != "" {
		name = amdVulkanNamesFor(ctx)[pci].display
		if name == "" {
			name = amdLspciName(ctx, pci)
		}
	}
	if name == "" {
		name = amdPCIIDsName(pciID, "/usr/share/misc/pci.ids", "/usr/share/hwdata/pci.ids")
	}
	if name == "" {
		return "AMD GPU (" + pciID + ")"
	}
	if pci != "" {
		amdNameCache.Store(pci, name)
	}
	return name
}

func amdVulkanNamesFor(ctx context.Context) map[string]amdVulkanName {
	amdVulkanMu.Lock()
	defer amdVulkanMu.Unlock()
	if len(amdVulkanNames) > 0 {
		return amdVulkanNames
	}
	// The full report: the summary form has no PCI bus fields.
	out, err := exec.CommandContext(ctx, "vulkaninfo").Output()
	if err == nil {
		amdVulkanNames = parseAMDVulkanSummary(string(out))
	}
	return amdVulkanNames
}

var (
	amdVulkanField  = regexp.MustCompile(`^\s*(deviceName|pciDomain|pciBus|pciDevice|pciFunction)\s*=\s*(.*?)\s*$`)
	amdVulkanDevice = regexp.MustCompile(`^GPU\d+:`)
	amdRADVSuffix   = regexp.MustCompile(`\s*\(RADV [^)]*\)\s*$`)
)

func parseAMDVulkanSummary(raw string) map[string]amdVulkanName {
	devices := []map[string]string{}
	var current map[string]string
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimRight(line, "\r")
		if amdVulkanDevice.MatchString(line) {
			current = map[string]string{}
			devices = append(devices, current)
			continue
		}
		if current == nil {
			continue
		}
		if match := amdVulkanField.FindStringSubmatch(line); match != nil {
			if _, seen := current[match[1]]; !seen {
				current[match[1]] = strings.Trim(match[2], "\"'")
			}
		}
	}
	result := map[string]amdVulkanName{}
	for _, device := range devices {
		bus, err1 := strconv.ParseUint(device["pciBus"], 0, 8)
		dev, err2 := strconv.ParseUint(device["pciDevice"], 0, 8)
		domain, _ := strconv.ParseUint(device["pciDomain"], 0, 16)
		function, _ := strconv.ParseUint(device["pciFunction"], 0, 8)
		name := strings.TrimSpace(device["deviceName"])
		if err1 != nil || err2 != nil || name == "" {
			continue
		}
		pci := fmt.Sprintf("%04x:%02x:%02x.%x", domain, bus, dev, function)
		result[pci] = amdVulkanName{display: strings.TrimSpace(amdRADVSuffix.ReplaceAllString(name, "")), detail: name}
	}
	return result
}

func amdLspciName(ctx context.Context, pci string) string {
	out, err := exec.CommandContext(ctx, "lspci", "-mm", "-s", pci).Output()
	if err != nil {
		return ""
	}
	return parseAMDLspciMM(string(out))
}

var amdQuoted = regexp.MustCompile(`"([^"]*)"`)

// parseAMDLspciMM reads `lspci -mm`: quoted class, vendor, device, then the
// subsystem vendor and device. The subsystem device names the exact board
// ("Radeon RX 7900 XT/7900 XTX") more narrowly than the chip, so it wins.
func parseAMDLspciMM(raw string) string {
	fields := amdQuoted.FindAllStringSubmatch(strings.TrimSpace(raw), -1)
	for _, index := range []int{4, 2} {
		if index < len(fields) {
			if name := amdNameFromPCIDescription(fields[index][1]); name != "" {
				return name
			}
		}
	}
	return ""
}

func amdPCIIDsName(pciID string, paths ...string) string {
	id := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(pciID)), "0x")
	if len(id) != 4 {
		return ""
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		vendor := false
		for _, line := range strings.Split(string(data), "\n") {
			if len(line) == 0 || line[0] == '#' {
				continue
			}
			if line[0] != '\t' {
				vendor = strings.HasPrefix(strings.ToLower(line), "1002 ")
				continue
			}
			if vendor && len(line) > 5 && strings.EqualFold(line[1:5], id) && line[5] == ' ' {
				if name := amdNameFromPCIDescription(strings.TrimSpace(line[6:])); name != "" {
					return name
				}
			}
		}
	}
	return ""
}

var amdBracketName = regexp.MustCompile(`\[([^\]]+)\]`)

// amdNameFromPCIDescription turns "Navi 31 [Radeon RX 7900 XT/7900 XTX]" into
// "AMD Radeon RX 7900 XT/7900 XTX"; brackets that are not a Radeon model
// ("[AMD/ATI]") yield nothing.
func amdNameFromPCIDescription(description string) string {
	for _, match := range amdBracketName.FindAllStringSubmatch(description, -1) {
		model := strings.TrimSpace(match[1])
		lower := strings.ToLower(model)
		if strings.HasPrefix(lower, "radeon ") {
			return "AMD " + model
		}
		if strings.Contains(lower, "radeon") || strings.HasPrefix(lower, "rx ") {
			return "AMD Radeon " + model
		}
	}
	return ""
}

// amdPCIBusID is the PCI address a DRM card's device link points at.
func amdPCIBusID(device string) string {
	resolved, err := filepath.EvalSymlinks(device)
	if err != nil {
		return ""
	}
	return strings.ToLower(filepath.Base(resolved))
}
