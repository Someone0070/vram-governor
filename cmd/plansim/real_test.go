package main

import (
	"bufio"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
	"vram-governor/internal/planner"
	"vram-governor/internal/planner/sim"
	"vram-governor/internal/trace"
)

// This fixture stays outside the public repository. Set PLANSIM_DATA_DIR to an
// admin export directory containing trace.jsonl and capability.json.
func TestRealTrace(t *testing.T) {
	dir := os.Getenv("PLANSIM_DATA_DIR")
	if dir == "" {
		t.Skip("set PLANSIM_DATA_DIR to private export directory")
	}
	start := time.Now()
	f, err := os.Open(filepath.Join(dir, "trace.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows := []trace.Record{}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 4096), 4<<20)
	for scanner.Scan() {
		var r trace.Record
		if err := json.Unmarshal(scanner.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, r)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "capability.json"))
	if err != nil {
		t.Fatal(err)
	}
	var views []planner.CapabilityView
	if err = json.Unmarshal(b, &views); err != nil {
		t.Fatal(err)
	}
	evidence := sim.BuildEvidence(rows, views)

	servedModels := map[string]bool{}
	byID := map[string]trace.Record{}
	for _, r := range rows {
		byID[r.ID] = r
		if r.StartedAt != nil && r.FinishedAt != nil && len(r.AcceleratorIDs) > 0 && r.Model != "" {
			servedModels[r.Model] = true
		}
	}
	for _, policy := range []string{"today", "planner"} {
		metrics, err := sim.ReplayRecords(evidence, rows, policy)
		if err != nil {
			t.Fatal(err)
		}
		missing := map[string]int{}
		for _, id := range metrics.Unplaced {
			if servedModels[byID[id].Model] {
				missing[byID[id].Model]++
			}
		}
		if len(missing) > 0 {
			t.Errorf("%s left served models unplaced: %v", policy, missing)
		}
		if policy == "today" {
			validation := sim.Validate(rows, metrics)
			if len(validation.MissingSimulated) > 0 {
				t.Errorf("%d actual served jobs absent from validation", len(validation.MissingSimulated))
			}
			t.Logf("validation: actual wait=%+v simulated wait=%+v actual service=%+v simulated service=%+v actual busy=%v simulated busy=%v", validation.ActualWait, validation.SimulatedWait, validation.ActualService, validation.SimulatedService, validation.ActualCardBusyShare, validation.SimulatedCardBusyShare)
			actual := validation.ActualService.Median
			if actual <= 0 || math.Abs(validation.SimulatedService.Median/actual-1) > .25 {
				t.Errorf("median service differs by more than 25%%")
			}
			for card, share := range validation.ActualCardBusyShare {
				if math.Abs(validation.SimulatedCardBusyShare[card]-share) > .15 {
					t.Errorf("busy share differs by more than .15 on %s", card)
				}
			}
			for _, card := range []string{"cmp170-node-gpu0", "cmp170-node-gpu1", "cmp170-node-gpu2"} {
				if _, ok := metrics.CardBusyShare[card]; !ok {
					t.Errorf("missing card %s", card)
				}
			}
		}
		t.Logf("%s: makespan=%.3f periods=%d mean_wait=%.3f p90_wait=%.3f switches=%d busy=%v unplaced=%d", policy, metrics.Makespan, len(metrics.BusyPeriods), metrics.MeanQueueWait, metrics.P90QueueWait, metrics.Switches, metrics.CardBusyShare, metrics.UnplacedCount)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Minute {
		t.Errorf("replay took %v; budget is 2 minutes", elapsed)
	} else {
		t.Logf("replay elapsed=%v", elapsed)
	}
}
