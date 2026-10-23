package api

import (
	"testing"
	"time"
)

func TestBurstDemandThreshold(t *testing.T) {
	if !BurstDemandJustifiesOn(5000, 3000, 120, 400) {
		t.Fatal("expected production-like queue to justify burst node")
	}
	if BurstDemandJustifiesOn(180, 100, 120, 30) {
		t.Fatal("small queue must not justify startup")
	}
	if BurstDemandJustifiesOn(300, 200, 120, 30) {
		t.Fatal("equal projected savings must not trigger")
	}
}

func TestBurstTransitionsRefuseReachableCut(t *testing.T) {
	now := time.Now()
	state := BurstState{NodeID: "pve5-node", Phase: BurstWaitingDown}
	if _, err := AdvanceBurstPhase(state, BurstCutting, now, true); err == nil {
		t.Fatal("reachable host was allowed to be cut")
	}
	state, err := AdvanceBurstPhase(state, BurstCutting, now, false)
	if err != nil || state.Phase != BurstCutting {
		t.Fatalf("safe transition failed: %+v %v", state, err)
	}
	state, err = AdvanceBurstPhase(state, BurstOff, now, false)
	if err != nil || state.LastOff == nil {
		t.Fatalf("off transition failed: %+v %v", state, err)
	}
}
