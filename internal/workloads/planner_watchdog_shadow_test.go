package workloads

import (
	"context"
	"testing"
	"time"
	"vram-governor/internal/store"
)

// A watchdog shadow persisted before a restart has no in-memory hold to
// release it; startup must drop it while keeping operator shadows.
func TestStartupDropsStrandedWatchdogShadow(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	if err := b.SavePlannerRuntime(ctx, store.PlannerRuntime{Mode: "live", ShadowModels: map[string]string{"glm-ocr": "progress watchdog: node disconnected or not ready", "other": "operator"}}); err != nil {
		t.Fatal(err)
	}
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	if err := m.ConfigurePlanner("live"); err != nil {
		t.Fatal(err)
	}
	got := m.PlannerRuntime().ShadowModels
	if _, ok := got["glm-ocr"]; ok || got["other"] != "operator" {
		t.Fatalf("shadows after startup = %v", got)
	}
	saved, err := b.GetPlannerRuntime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := saved.ShadowModels["glm-ocr"]; ok {
		t.Fatal("stranded watchdog shadow was not cleared durably")
	}
}
