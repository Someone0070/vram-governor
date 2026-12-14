package workloads

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"vram-governor/internal/store"
)

func TestRemovedRouteOnLiveCardDoesNotFenceIt(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), time.Second)
	m.mu.Lock()
	m.targets["node-llm-gpu0"] = Target{ID: "node-llm-gpu0", NodeID: "node", AcceleratorID: "node-gpu0"}
	m.mu.Unlock()
	// The split route that also used node-gpu0 was removed from the node.
	if !m.routeRemovedFromLiveCard("node-llm-gpus0-3", "node-gpu0") {
		t.Fatal("a removed route on a card the node still advertises must not fence it")
	}
	// A registered route is never treated as removed.
	if m.routeRemovedFromLiveCard("node-llm-gpu0", "node-gpu0") {
		t.Fatal("registered route reported as removed")
	}
	// Nothing is known about this card (node offline / not registered yet): keep fencing.
	if m.routeRemovedFromLiveCard("other-llm-gpu0", "other-gpu0") {
		t.Fatal("a route on an unknown card must keep fencing until the node reports")
	}
}
