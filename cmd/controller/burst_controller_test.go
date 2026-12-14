package main

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"

	"vram-governor/internal/domain"
	"vram-governor/internal/workloads"
)

func queuedBurstWorkload(model string, features ...string) *domain.Workload {
	payload, _ := json.Marshal(map[string]string{"model": model})
	return &domain.Workload{Status: domain.WorkloadQueued, Request: domain.WorkloadRequest{Payload: payload, Bounds: domain.WorkloadBounds{ContextTokens: 1000, MaxOutput: 500}, CapabilityRequirements: domain.CapabilityRequirements{Features: features}}}
}

func TestBurstDemandIsFleetWideAndLimitedToServableModels(t *testing.T) {
	vision := false
	pools := map[string]workloads.ModelPool{"text": {Slots: 2, DecodeTPS: 10}, "text-only": {Slots: 1, DecodeTPS: 5, Vision: &vision}}
	rows := []*domain.Workload{queuedBurstWorkload("text"), queuedBurstWorkload("absent"), queuedBurstWorkload("text-only", "vision"), queuedBurstWorkload("text-only")}
	eligible := burstEligibleDemand(rows, pools)
	if len(eligible) != 2 {
		t.Fatalf("eligible queued demand=%d, want text and text-only; queued rows intentionally have no accelerator assignment", len(eligible))
	}
}

func TestBurstDrainUsesMeasuredRates(t *testing.T) {
	work := map[string]float64{"m": 1000}
	online, withNode, ok := burstDrainTimes(work, map[string]float64{"m": 10}, map[string]float64{"m": 10})
	if !ok || online != 100 || withNode != 50 {
		t.Fatalf("drains=(%v,%v,%t), want rates-derived (100,50,true)", online, withNode, ok)
	}
	fasterOnline, fasterWithNode, ok := burstDrainTimes(work, map[string]float64{"m": 100}, map[string]float64{"m": 100})
	if !ok || fasterOnline != 10 || fasterWithNode != 5 {
		t.Fatalf("faster measured rates drains=(%v,%v,%t), want (10,5,true)", fasterOnline, fasterWithNode, ok)
	}
	// no connected node serves the model: only the burst node can drain it
	if online, withNode, ok := burstDrainTimes(work, map[string]float64{}, map[string]float64{"m": 1}); !ok || !math.IsInf(online, 1) || withNode <= 0 || math.IsInf(withNode, 1) {
		t.Fatalf("model served only by the burst node: drains=(%v,%v,%t), want (+Inf,finite,true)", online, withNode, ok)
	}
	if _, _, ok := burstDrainTimes(work, map[string]float64{"m": 10}, map[string]float64{}); ok {
		t.Fatal("unmeasured burst node rate produced a drain estimate")
	}
}

func TestBurstMisconfigurationDoesNotRejectControllerStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller.yaml")
	config := "auth:\n  credentials: []\nburst_nodes:\n  - node_id: sleeping-node\n    mode: burst\n    plug: missing-plug\n    poweroff_ssh: {}\n"
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, checked, err := prepareController([]string{"-config", path, "-check-config"}, &bytes.Buffer{}, &bytes.Buffer{}); err != nil || !checked {
		t.Fatalf("burst-only misconfiguration stopped controller config load: checked=%t err=%v", checked, err)
	}
}
