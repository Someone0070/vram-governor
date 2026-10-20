package workloads

import (
	"context"
	"testing"
	"time"

	"vram-governor/internal/store"
)

// Submit's synchronous reconcile must give up within its budget while
// another residency operation runs: in a burst, 124 handlers waited here
// behind each other's full passes and admitted streams never attached.
func TestSubmitReconcileRespectsItsBudgetDuringResidencyOperation(t *testing.T) {
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer mgr.Close()
	release, err := mgr.beginResidencyOperation(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	started := time.Now()
	if mgr.tryReconcileWithin(context.Background(), 50*time.Millisecond) {
		t.Fatal("reconciled while another residency operation held the fence")
	}
	if took := time.Since(started); took > 500*time.Millisecond {
		t.Fatalf("waited %s beyond a 50ms budget", took)
	}
}
