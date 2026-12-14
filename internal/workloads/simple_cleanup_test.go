package workloads

import (
	"context"
	"net/http"
	"testing"

	"vram-governor/internal/domain"
)

// A simple-scheduler run never owns a node slot; terminal cleanup must not fail
// it. Every simple job failed "checkpoint cleanup binding is unavailable" on
// 2026-11-14 because the final stream payload replaced the (absent) binding.
func TestSimpleRunCleanupNeedsNoCheckpointBinding(t *testing.T) {
	for _, withResolver := range []bool{false, true} {
		a := NewHTTPAdapter("llama", "llama", http.DefaultClient)
		if withResolver {
			a.checkpointResolver = func(context.Context, Target) (NodeControl, string, bool) { return nil, "", false }
		}
		a.markSimpleRun("http-run-1")
		h := &domain.ExecutionHandle{ExternalID: "http-run-1", Opaque: []byte(`{"choices":[]}`)}
		if err := a.releaseCheckpointBinding(context.Background(), h, Target{}); err != nil {
			t.Fatalf("resolver=%v: simple run cleanup failed: %v", withResolver, err)
		}
	}
	// A legacy run without a binding still errors when a resolver is attached.
	a := NewHTTPAdapter("llama", "llama", http.DefaultClient)
	a.checkpointResolver = func(context.Context, Target) (NodeControl, string, bool) { return nil, "", false }
	if err := a.releaseCheckpointBinding(context.Background(), &domain.ExecutionHandle{ExternalID: "legacy", Opaque: []byte(`{}`)}, Target{}); err == nil {
		t.Fatal("legacy run without a binding must still be reported")
	}
}
