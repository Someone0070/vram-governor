package nodeagent

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/wsproto"
)

func TestTelemetrySamplingPreservesLastInventoryAfterDriverFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	query := func(context.Context) ([]wsproto.AcceleratorTelemetry, error) {
		if calls.Add(1) == 1 {
			return []wsproto.AcceleratorTelemetry{{Index: 0, Name: "gpu0", VRAMTotalMB: 10240, VRAMUsedMB: 2048}}, nil
		}
		return nil, errors.New("driver temporarily busy")
	}
	out := make(chan wsproto.TelemetryPayload, 1)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	go telemetrySamplingLoop(ctx, &Config{NodeID: "node-a", HeartbeatIntervalSeconds: 1}, log, &SystemSampler{}, nil, query, out)

	first := <-out
	if len(first.Accelerators) != 1 || first.Accelerators[0].VRAMUsedMB != 2048 {
		t.Fatalf("unexpected initial inventory: %+v", first.Accelerators)
	}
	select {
	case second := <-out:
		if len(second.Accelerators) != 1 || second.Accelerators[0].Name != "gpu0" {
			t.Fatalf("last good inventory was discarded: %+v", second.Accelerators)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("telemetry loop did not publish after a transient driver failure")
	}
}

func TestDiscoverAdaptersAddsStableAcceleratorIDsToLegacyIndexRoutes(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := &Config{NodeID: "cmp170-node", RuntimePackTargets: []wsproto.AdapterAdvertisement{{
		ID: "speech-gpu4", Adapter: "speech", Endpoint: "http://127.0.0.1:9449/gpu4",
		AcceleratorIndex: 4, CompanionAcceleratorIndexes: []int{2, 5},
	}}}
	got := discoverAdaptersForSession(context.Background(), cfg, log, nil, false)
	if len(got) != 1 || got[0].AcceleratorID != "cmp170-node-gpu4" || len(got[0].CompanionAcceleratorIDs) != 2 || got[0].CompanionAcceleratorIDs[0] != "cmp170-node-gpu2" || got[0].CompanionAcceleratorIDs[1] != "cmp170-node-gpu5" {
		t.Fatalf("stable accelerator identities = %+v", got)
	}
}

func TestLlamaUnitStateAndDisabledAdvertisement(t *testing.T) {
	state := parseLlamaUnitState("LoadState=loaded\nUnitFileState=disabled\nActiveState=inactive\n")
	if state.name() != "disabled" {
		t.Fatalf("unit state = %q", state.name())
	}
	absent := parseLlamaUnitState("LoadState=not-found\nUnitFileState=\nActiveState=inactive\n")
	if absent.name() != "absent" {
		t.Fatalf("absent unit state = %q", absent.name())
	}
	advertisement := disabledLlamaAdvertisement("node-a", LlamaCPPServerConfig{
		ID: "router-a", Endpoint: "http://127.0.0.1:8000", AcceleratorIndex: 2,
		CompanionAcceleratorIndexes: []int{3}, ModelPaths: map[string]string{"model-b": "/models/b", "model-a": "/models/a"},
	})
	if !advertisement.Disabled || advertisement.ID != "router-a" || advertisement.Endpoint != "http://127.0.0.1:8000" ||
		len(advertisement.Models) != 2 || advertisement.Models[0] != "model-a" || advertisement.Models[1] != "model-b" {
		t.Fatalf("disabled route advertisement = %+v", advertisement)
	}
}
