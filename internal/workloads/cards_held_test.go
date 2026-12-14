package workloads

import (
	"testing"
	"time"

	"vram-governor/internal/store"
)

// A two-card route whose first card is held by another route's running job
// cannot start; the free one-card route on its other card must not wait for it.
func TestRouteCardsHeldElsewhere(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	split := Target{ID: "split", Adapter: "llamacpp", AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1"}, Enabled: true}
	pair := Target{ID: "pair", Adapter: "llamacpp", AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu2"}, Enabled: true}
	single := Target{ID: "single", Adapter: "llamacpp", AcceleratorID: "gpu2", Enabled: true}
	for _, target := range []Target{split, pair, single} {
		m.RegisterTarget(target)
	}
	if m.routeCardsHeldElsewhere(pair) || m.routeCardsHeldElsewhere(single) {
		t.Fatal("idle fleet reported held cards")
	}
	m.placementMu.Lock()
	m.activePlacements["job"] = activePlacement{workloadID: "job", targetID: "split", acceleratorID: "gpu0"}
	m.placementMu.Unlock()
	if !m.routeCardsHeldElsewhere(pair) {
		t.Fatal("pair shares gpu0 with the running split route but was not reported held")
	}
	if m.routeCardsHeldElsewhere(single) {
		t.Fatal("single gpu2 route is free but was reported held")
	}
	if m.routeCardsHeldElsewhere(split) {
		t.Fatal("a route's own running work must not count as held elsewhere")
	}
}
