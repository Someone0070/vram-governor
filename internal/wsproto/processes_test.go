package wsproto

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestTelemetryProcessVRAMWireContract(t *testing.T) {
	at := time.Date(2026, 10, 22, 12, 0, 0, 0, time.UTC)
	payload := TelemetryPayload{NodeID: "cmp170", Processes: []RuntimeVRAMObservation{{TargetID: "cmp170-video-managed", AcceleratorID: "cmp170-gpu0", Model: "", PID: 42, VRAMUsedMB: 128, Yielding: true, SampledAt: at}}}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	var wire struct{ Processes []map[string]any }
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"target_id": "cmp170-video-managed", "accelerator_id": "cmp170-gpu0", "model": "", "pid": float64(42), "vram_used_mb": float64(128), "yielding": true, "sampled_at": "2026-10-22T12:00:00Z"}
	if len(wire.Processes) != 1 || !reflect.DeepEqual(wire.Processes[0], want) {
		t.Fatalf("%s", raw)
	}
	var decoded TelemetryPayload
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded.Processes, payload.Processes) {
		t.Fatal(decoded.Processes)
	}
}
