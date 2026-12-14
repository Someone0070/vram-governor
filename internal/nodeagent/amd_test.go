package nodeagent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeAMDFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestAMDSysfsTelemetryReportsMeasuredUnifiedMemory(t *testing.T) {
	root := t.TempDir()
	device := filepath.Join(root, "card0", "device")
	writeAMDFixture(t, filepath.Join(device, "vendor"), "0x1002\n")
	writeAMDFixture(t, filepath.Join(device, "device"), "0x1900\n")
	writeAMDFixture(t, filepath.Join(device, "mem_info_vram_total"), "17179869184\n")
	writeAMDFixture(t, filepath.Join(device, "mem_info_vram_used"), "8589934592\n")
	writeAMDFixture(t, filepath.Join(device, "gpu_busy_percent"), "45\n")
	hwmon := filepath.Join(device, "hwmon", "hwmon7")
	writeAMDFixture(t, filepath.Join(hwmon, "name"), "amdgpu\n")
	writeAMDFixture(t, filepath.Join(hwmon, "temp1_input"), "42000\n")
	writeAMDFixture(t, filepath.Join(hwmon, "power1_average"), "5000000\n")
	writeAMDFixture(t, filepath.Join(hwmon, "freq1_input"), "800000000\n")
	writeAMDFixture(t, filepath.Join(root, "card1", "device", "vendor"), "0x10de\n")
	rows, err := queryAMDGPUTelemetry(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected one AMD card, got %d", len(rows))
	}
	row := rows[0]
	if row.Index != 0 || row.Vendor != "amd" || row.MemoryKind != "unified" || row.Driver != "amdgpu" || row.VRAMTotalMB != 16384 || row.VRAMUsedMB != 8192 || row.VRAMFreeMB != 8192 || row.UtilizationPct != 45 || row.TemperatureC != 42 || row.PowerDrawW != 5 || row.GraphicsClockMHz != 800 {
		t.Fatalf("unexpected AMD telemetry: %+v", row)
	}
}

func TestAMDSysfsTelemetryRejectsInvalidRequiredMemory(t *testing.T) {
	root := t.TempDir()
	device := filepath.Join(root, "card0", "device")
	writeAMDFixture(t, filepath.Join(device, "vendor"), "0x1002\n")
	writeAMDFixture(t, filepath.Join(device, "mem_info_vram_total"), "not-a-number\n")
	writeAMDFixture(t, filepath.Join(device, "mem_info_vram_used"), "10\n")
	if _, err := queryAMDGPUTelemetry(context.Background(), root); err == nil {
		t.Fatal("invalid AMD memory was accepted")
	}
}

func TestNvidiaTelemetryRetainsVendorAndDedicatedMemory(t *testing.T) {
	rows, err := parseNvidiaSMICSV("0, RTX 3080, 10240, 1024, 9216, 25, 55\n")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Vendor != "nvidia" || rows[0].MemoryKind != "dedicated" || rows[0].VRAMFreeMB != 9216 {
		t.Fatalf("unexpected NVIDIA telemetry: %+v", rows)
	}
}

func TestAMDVulkanSummaryMatchesPCIAndKeepsDriverDetail(t *testing.T) {
	fixture := `GPU0:
	deviceName = AMD Radeon RX 7900 XT (RADV NAVI31)
	pciDomain = 0
	pciBus = 3
	pciDevice = 0
	pciFunction = 0
GPU1:
	deviceName = AMD Radeon RX 6900 XT (RADV NAVI21)
	pciDomain = 0
	pciBus = 4
	pciDevice = 0
	pciFunction = 0`
	names := parseAMDVulkanSummary(fixture)
	name, ok := names["0000:03:00.0"]
	if !ok || name.display != "AMD Radeon RX 7900 XT" || name.detail != "AMD Radeon RX 7900 XT (RADV NAVI31)" {
		t.Fatalf("unexpected Vulkan match/detail: %+v, found=%v", name, ok)
	}
	if _, ok := names["0000:03:00.0"]; !ok || names["0000:04:00.0"].display != "AMD Radeon RX 6900 XT" {
		t.Fatalf("Vulkan devices not independently matched by PCI: %+v", names)
	}
}

func TestAMDLspciAndPCIIDsFixtures(t *testing.T) {
	lspci := `03:00.0 "VGA compatible controller" "Advanced Micro Devices, Inc. [AMD/ATI]" "Navi 31 [Radeon RX 7900 XT/7900 XTX]" "ASRock" "Device 1234"`
	if got := parseAMDLspciMM(lspci); got != "AMD Radeon RX 7900 XT/7900 XTX" {
		t.Fatalf("unexpected lspci name: %q", got)
	}
	path := filepath.Join(t.TempDir(), "pci.ids")
	writeAMDFixture(t, path, "1002  Advanced Micro Devices, Inc. [AMD/ATI]\n\t744c  Navi 31 [Radeon RX 7900 XT/7900 XTX]\n\t73bf  Navi 21 [Radeon RX 6900 XT/6800 XT]\n")
	for id, want := range map[string]string{"0x744c": "AMD Radeon RX 7900 XT/7900 XTX", "0x73bf": "AMD Radeon RX 6900 XT/6800 XT"} {
		if got := amdPCIIDsName(id, path); got != want {
			t.Errorf("amdPCIIDsName(%q) = %q, want %q", id, got, want)
		}
	}
}

func TestAMDNameSourcesHaveNoStaticTable(t *testing.T) {
	// Reference boards list AMD as subsystem vendor; "[AMD/ATI]" is not a model.
	lspci := `05:00.0 "VGA compatible controller" "Advanced Micro Devices, Inc. [AMD/ATI]" "Navi 31 [Radeon RX 7900 XT/7900 XTX/7900M]" -rcc -p00 "Advanced Micro Devices, Inc. [AMD/ATI]" "Navi 31 [Radeon RX 7900 XT/7900 XTX]"`
	if got := parseAMDLspciMM(lspci); got != "AMD Radeon RX 7900 XT/7900 XTX" {
		t.Fatalf("unexpected lspci name: %q", got)
	}
	if got := amdNameFromPCIDescription("Advanced Micro Devices, Inc. [AMD/ATI]"); got != "" {
		t.Fatalf("vendor bracket taken as a model: %q", got)
	}
	// No source answers: the raw PCI id, never a guessed model.
	if got := amdCardMarketingName(context.Background(), t.TempDir(), "0x744c"); got != "AMD GPU (0x744c)" && !strings.Contains(got, "7900") {
		t.Fatalf("unexpected fallback: %q", got)
	}
	src, err := os.ReadFile("amd.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(src), "0x73bf") || strings.Contains(string(src), "--summary") {
		t.Fatal("amd.go must not hardcode card names or use vulkaninfo --summary (it has no PCI fields)")
	}
}
