package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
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

func TestCLIAllUnplacedReportsThenFails(t *testing.T) {
	dir := t.TempDir()
	tracePath := filepath.Join(dir, "trace.jsonl")
	capPath := filepath.Join(dir, "capability.json")
	r := trace.Record{ID: "missing", Arrival: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Model: "no-evidence", MaxOutput: 10}
	b, _ := json.Marshal(r)
	if err := os.WriteFile(tracePath, b, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(capPath, []byte("[]"), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err := execute([]string{"-trace", tracePath, "-capability", capPath}, &out)
	if err == nil || !strings.Contains(err.Error(), "every job is unplaced") {
		t.Fatalf("all-unplaced run succeeded: %v", err)
	}
	var result []sim.Metrics
	if err := json.Unmarshal(out.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	for _, m := range result {
		if m.UnplacedCount != 1 || len(m.UnplacedExamples) != 1 || m.UnplacedExamples[0].Reason == "" {
			t.Fatal(m)
		}
	}
}
func TestCLIValidateAndDetails(t *testing.T) {
	dir := t.TempDir()
	tracePath := filepath.Join(dir, "trace.jsonl")
	capPath := filepath.Join(dir, "capability.json")
	arrival := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	start := arrival.Add(5 * time.Second)
	finish := start.Add(10 * time.Second)
	r := trace.Record{ID: "j", Arrival: arrival, AdmittedAt: &start, StartedAt: &start, FinishedAt: &finish, Status: "succeeded", Model: "m", TargetID: "target", AcceleratorIDs: []string{"n-gpu2"}, CompletionTokens: 100, DecodeTPS: 10}
	b, _ := json.Marshal(r)
	if err := os.WriteFile(tracePath, b, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(capPath, []byte("[]"), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := execute([]string{"-validate", "-details", "-trace", tracePath, "-capability", capPath}, &out); err != nil {
		t.Fatal(err)
	}
	var result struct {
		Validation sim.Validation
		Comparison []sim.Metrics
	}
	if err := json.Unmarshal(out.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Validation.ActualWait.Median != 5 || result.Validation.SimulatedWait.Median != 0 || result.Validation.ActualService.Median != 10 || len(result.Validation.PerJob) != 1 || len(result.Comparison) != 2 {
		t.Fatalf("wrong validation output: %s", out.String())
	}
	for _, m := range result.Comparison {
		if len(m.Jobs) != 1 || m.CardBusyShare["n-gpu2"] <= 0 || m.UnplacedCount != 0 {
			t.Fatal(m)
		}
	}
}
