package workloads

import (
	"context"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func TestResidentServesDuringAnotherModelsRecovery(t *testing.T) {
	m, backing, target := eventTestManager(t)
	defer m.Close()
	ctx := context.Background()
	other := target
	other.ID = "node-three-cards"
	other.CompanionAcceleratorIDs = []string{"node-gpu1", "node-gpu2"}
	other.ResidentModels = nil
	m.RegisterTarget(other)
	_, _, err := backing.AllocateResidencyTransition(ctx, &domain.ResidencyTransition{ID: "lost-load", IdempotencyKey: "lost-load", TargetID: other.ID, AcceleratorID: other.AcceleratorID, Model: "next", FromTier: domain.ResidencyColdDisk, ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionRunning, CreatedAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	m.initializeResidencyRecovery(ctx)
	m.SetNodeCommandAvailability(target.NodeID, []string{other.ID}, targetAccelerators(other))
	if m.runtimeUnavailable(target, "old") {
		t.Fatal("node's card-scoped fence blocked a loaded resident")
	}
	if !m.runtimeUnavailable(target, "next") {
		t.Fatal("node's fence admitted a nonresident")
	}
	if reason := m.unresolvedResidencyBlocker(ctx, target, "next"); reason == "" {
		t.Fatal("nonresident load escaped the fence")
	}
	release, ok := m.beginTargetResidencyRecovery(other, true)
	if !ok {
		t.Fatal("recovery could not start")
	}
	defer release()
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "resident-job"}}
	reservation, admitted, reason, err := m.reserveTarget(ctx, target, w, Requirements{Model: "old"})
	if err != nil || !admitted {
		t.Fatalf("resident blocked: %s %v resident=%v current=%v", reason, err, target.ResidentModels, m.targetByID(target.ID).ResidentModels)
	}
	m.confirmReservationBackendStopped(reservation)
	if err := m.releaseTarget(ctx, reservation); err != nil {
		t.Fatal(err)
	}
	if _, _, err := backing.AllocateResidencyTransition(ctx, &domain.ResidencyTransition{ID: "unload-resident", IdempotencyKey: "unload-resident", TargetID: target.ID, AcceleratorID: target.AcceleratorID, Model: "old", FromTier: domain.ResidencyHotVRAM, ToTier: domain.ResidencyColdDisk, Status: domain.ResidencyTransitionRunning, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	m.initializeResidencyRecovery(ctx)
	if !m.runtimeUnavailable(target, "old") {
		t.Fatal("node fence ignored resident unload")
	}
	if reason := m.unresolvedResidencyBlocker(ctx, target, "old"); reason == "" {
		t.Fatal("unloading resident was admitted")
	}
}

func TestLoadDispatchRejectsOverlappingResidentCards(t *testing.T) {
	m, _, target := eventTestManager(t)
	defer m.Close()
	other := target
	other.ID = "node-three-cards"
	other.Models = []string{"next"}
	other.ResidentModels = nil
	other.CompanionAcceleratorIDs = []string{"node-gpu1", "node-gpu2"}
	m.RegisterTarget(other)
	sent := false
	m.SetNodeControl(func(context.Context, string, string, map[string]any, string) (map[string]any, error) {
		sent = true
		return nil, nil
	})
	lifecycle, _ := m.adapterLifecycle(other.Adapter)
	_, err := m.transitionModel(context.Background(), lifecycle, other, "next", domain.ResidencyHotVRAM, "planner", "planner", "", "guard", nil)
	if err == nil || !strings.Contains(err.Error(), "requires reclaim") || sent {
		t.Fatalf("occupied cards reached load: sent=%t err=%v", sent, err)
	}
}

func TestReclaimRetainsVerifiedWarmCapability(t *testing.T) {
	target := Target{CapabilityRevision: domain.CapabilityContractVersion, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsWarmRAM: true, WarmRAMVerified: true, WarmRAMVerification: "measured"}}
	if got := reclaimResidencyTier(target); got != domain.ResidencyWarmRAM {
		t.Fatalf("reclaim discarded warm tier: %s", got)
	}
	target.Capabilities.WarmRAMVerified = false
	if got := reclaimResidencyTier(target); got != domain.ResidencyColdDisk {
		t.Fatalf("unverified warm tier admitted: %s", got)
	}
}

func TestResidencyRecoveryQueriesConnectedUnreadyNode(t *testing.T) {
	m, backing, target := eventTestManager(t)
	defer m.Close()
	ctx := context.Background()
	if err := backing.UpdateObserved(ctx, target.NodeID, func(observed *domain.Observed, _ *[]domain.Accelerator) { observed.Ready = false }); err != nil {
		t.Fatal(err)
	}
	if m.nodeReady(ctx, target.NodeID) {
		t.Fatal("unready node admitted a mutation")
	}
	if !m.nodeRecoveryConnected(ctx, target.NodeID) {
		t.Fatal("pending command readiness blocked recovery query")
	}
}
