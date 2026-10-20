package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
	"vram-governor/internal/planner/sim"
	"vram-governor/internal/trace"
)

func TestPlannerCLIExports(t *testing.T) {
	dir := t.TempDir()
	traceFile := filepath.Join(dir, "trace.jsonl")
	capFile := filepath.Join(dir, "capability.json")
	record := trace.Record{ID: "j", Arrival: time.Now(), Model: "m", MaxOutput: 100, CompletionTokens: 10}
	b, _ := json.Marshal(record)
	if err := os.WriteFile(traceFile, append(b, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	view := planner.CapabilityView{Model: "m", Cards: []string{"n-gpu0"}, Config: capability.Config{Context: 1000, Slots: 1}, Fit: capability.Model{Devices: map[string]capability.Coefficients{"n-gpu0": {Fixed: 100, PerToken: 1, Count: 1}}}, LoadTime: map[string]float64{"disk": 2}, SpeedCurve: []capability.SpeedPoint{{Model: "m", Concurrency: 1, DecodeTPS: 10, PromptTPS: 100}}}
	b, _ = json.Marshal([]planner.CapabilityView{view})
	if err := os.WriteFile(capFile, b, 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := execute([]string{"-trace", traceFile, "-capability", capFile}, &out); err != nil {
		t.Fatal(err)
	}
	var metrics []sim.Metrics
	if err := json.Unmarshal(out.Bytes(), &metrics); err != nil || len(metrics) != 2 {
		t.Fatalf("%s %v", out.String(), err)
	}
	for _, m := range metrics {
		if len(m.Unplaced) != 0 || m.Makespan != 3 {
			t.Fatalf("wrong export replay: %+v", m)
		}
	}
	if err := execute(nil, &out); err == nil {
		t.Fatal("accepted missing sources")
	}
}
