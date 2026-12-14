package nodeagent

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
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
	rows, err := parseNvidiaSMICSV("0, NVIDIA GeForce RTX 2080 Ti, 11264, 300, 10964, 3, 31, 580.178.04, 21.5, 280.00, 0, 300, 405, 1, 8, P8, 00000000:06:00.0, GPU-test-uuid\n")
	if err != nil || len(rows) != 1 || rows[0].PowerDrawW != 21.5 || rows[0].PowerLimitW != 280 || rows[0].PCIBusID != "0000:06:00.0" || rows[0].GPUUUID != "GPU-test-uuid" || rows[0].PerformanceState != "P8" {
		t.Fatalf("rows %+v err %v", rows, err)
	}
}

func TestGPUIndexSharedMigrationAndMovedSlotCases(t *testing.T) {
	cases := []struct {
		name, table string
		rows        []wsproto.AcceleratorTelemetry
		want        map[string]int
		entries     map[string]int
	}{
		{"legacy migration", `{"0000:04:00.0":4}`, []wsproto.AcceleratorTelemetry{{Name: "nvidia", Vendor: "nvidia", GPUUUID: "uuid-a", PCIBusID: "0000:04:00.0"}}, map[string]int{"nvidia": 4}, map[string]int{"GPU-uuid-a": 4, "0000:04:00.0": 4}},
		{"moved slot", `{"GPU-uuid-a":4,"0000:04:00.0":4}`, []wsproto.AcceleratorTelemetry{{Name: "nvidia", Vendor: "nvidia", GPUUUID: "uuid-a", PCIBusID: "0000:05:00.0"}}, map[string]int{"nvidia": 4}, map[string]int{"GPU-uuid-a": 4, "0000:04:00.0": 4}},
		{"new card cannot inherit old slot", `{"GPU-uuid-a":4,"0000:04:00.0":4}`, []wsproto.AcceleratorTelemetry{{Name: "new", Vendor: "nvidia", GPUUUID: "uuid-b", PCIBusID: "0000:04:00.0"}}, map[string]int{"new": 0}, map[string]int{"GPU-uuid-a": 4, "0000:04:00.0": 4, "GPU-uuid-b": 0}},
		{"AMD PCI only", `{"0000:04:00.0":4}`, []wsproto.AcceleratorTelemetry{{Name: "amd", Vendor: "amd", PCIBusID: "0000:04:00.0"}}, map[string]int{"amd": 4}, map[string]int{"0000:04:00.0": 4}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "gpu-index.json")
			if err := os.WriteFile(path, []byte(tc.table), 0600); err != nil {
				t.Fatal(err)
			}
			assignStableIndexes(tc.rows, path)
			for _, row := range tc.rows {
				if row.Index != tc.want[row.Name] {
					t.Fatalf("%s index=%d want=%d", row.Name, row.Index, tc.want[row.Name])
				}
			}
			var got map[string]int
			data, _ := os.ReadFile(path)
			_ = json.Unmarshal(data, &got)
			for key, value := range tc.entries {
				if got[key] != value {
					t.Fatalf("table[%q]=%d want=%d (%v)", key, got[key], value, got)
				}
			}
		})
	}
}

func TestReservedAcceleratorsFailClosedAndFilterByUUID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gpu-reserved.json")
	rows := []wsproto.AcceleratorTelemetry{{Index: 4, GPUUUID: "GPU-miner", PCIBusID: "0000:04:00.0"}, {Index: 5, GPUUUID: "GPU-lb", PCIBusID: "0000:05:00.0"}}
	if err := os.WriteFile(path, []byte(`[{"id":"GPU-miner","use":"mining"}]`), 0600); err != nil {
		t.Fatal(err)
	}
	got, _, err := filterReservedAccelerators(rows, path)
	if err != nil || len(got) != 1 || got[0].Index != 5 {
		t.Fatalf("rows=%+v err=%v", got, err)
	}
	if err := os.WriteFile(path, []byte(`not json`), 0600); err != nil {
		t.Fatal(err)
	}
	got, _, err = filterReservedAccelerators(rows, path)
	if err == nil || len(got) != 0 {
		t.Fatalf("invalid reservations must fail closed: rows=%+v err=%v", got, err)
	}
}

func TestParseNvidiaSMIKeepsHealthyCardsWhenOneNeedsReset(t *testing.T) {
	// USB worker, 2026-11-09: GPU 0's GSP firmware failed to boot
	out := "0, Quadro RTX 6000, 24576, 1, 24021, [N/A], [GPU requires reset], 580.178.04, [N/A], [N/A], [GPU requires reset], [N/A], [N/A], [N/A], [N/A], [GPU requires reset], 00000000:01:00.0, GPU-82e80ec2-7ec9-2648-fbaa-083655071ab0\n" +
		"1, Quadro RTX 6000, 24576, 1, 24021, 0, 23, 580.178.04, 17.94, 260.00, 33, 300, 405, 1, 8, P8, 00000000:02:00.0, GPU-b4f8bf42-0c69-d158-8301-c568ee5c8e25\n"
	rows, err := parseNvidiaSMICSV(out)
	if err != nil || len(rows) != 1 || rows[0].GPUUUID != "GPU-b4f8bf42-0c69-d158-8301-c568ee5c8e25" || rows[0].PCIBusID != "0000:02:00.0" {
		t.Fatalf("healthy card lost: rows=%+v err=%v", rows, err)
	}
	if rows, err := parseNvidiaSMICSV(strings.SplitN(out, "\n", 2)[0]); err == nil || len(rows) != 0 {
		t.Fatalf("all rows unusable must fail: rows=%+v err=%v", rows, err)
	}
}
