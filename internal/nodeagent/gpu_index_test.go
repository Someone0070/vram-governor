package nodeagent

import (
	"os"
	"path/filepath"
	"testing"

	"vram-governor/internal/wsproto"
)

func TestStableGPUIndexesSurviveANewCardInAnEarlierSlot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gpu-index.json")
	// Before: RTX 4070 at 07:00.0 and the 6900 XT at 05:00.0.
	before := []wsproto.AcceleratorTelemetry{{Index: 0, Name: "4070", PCIBusID: "0000:07:00.0"}, {Index: 1, Name: "6900", PCIBusID: "0000:05:00.0"}}
	assignStableIndexes(before, path)
	if before[0].Index != 0 || before[1].Index != 1 {
		t.Fatalf("first run should keep the reported order: %+v", before)
	}
	// After: a 2080 Ti at 06:00.0 is reported first by nvidia-smi.
	after := []wsproto.AcceleratorTelemetry{{Index: 0, Name: "2080", PCIBusID: "0000:06:00.0"}, {Index: 1, Name: "4070", PCIBusID: "0000:07:00.0"}, {Index: 2, Name: "6900", PCIBusID: "0000:05:00.0"}}
	assignStableIndexes(after, path)
	got := map[string]int{}
	for _, row := range after {
		got[row.Name] = row.Index
	}
	if got["4070"] != 0 || got["6900"] != 1 || got["2080"] != 2 || after[0].Name != "4070" {
		t.Fatalf("existing cards must keep their numbers: %+v", after)
	}
	if data, _ := os.ReadFile(path); len(data) == 0 {
		t.Fatal("table not saved")
	}
	if normalizePCIBusID("00000000:06:00.0") != "0000:06:00.0" {
		t.Fatal(normalizePCIBusID("00000000:06:00.0"))
	}
}

func TestParseNvidiaSMIWithBusIDKeepsTelemetry(t *testing.T) {
	rows, err := parseNvidiaSMICSV("0, NVIDIA GeForce RTX 2080 Ti, 11264, 300, 10964, 3, 31, 580.178.04, 21.5, 280.00, 0, 300, 405, 1, 8, P8, 00000000:06:00.0\n")
	if err != nil || len(rows) != 1 || rows[0].PowerDrawW != 21.5 || rows[0].PowerLimitW != 280 || rows[0].PCIBusID != "0000:06:00.0" || rows[0].PerformanceState != "P8" {
		t.Fatalf("rows %+v err %v", rows, err)
	}
}
