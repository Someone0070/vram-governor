package nodeagent

import (
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/planner"
	"vram-governor/internal/warmkeeper"
	"vram-governor/internal/wsproto"
)

func TestWarmHintAtomicRankedRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "hint.json")
	hint := wsproto.WarmHintPayload{At: time.Now().UTC(), Models: []string{"gemma"}, Ranked: []planner.RAMPin{{Model: "gemma", Value: 3300, Bytes: 20 << 30}}, ParkedKVBytes: 4 << 30}
	data, _ := json.Marshal(hint)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	writeWarmHint(path, data, log)
	// Concurrent readers must see whole documents while hints are replaced.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			writeWarmHint(path, data, log)
		}
	}()
	reads := 0
	for i := 0; i < 100; i++ {
		got, err := os.ReadFile(path)
		if err != nil {
			// Windows can deny a read while its rename operation holds a handle.
			if runtime.GOOS == "windows" {
				continue
			}
			t.Fatal(err)
		}
		reads++
		var received wsproto.WarmHintPayload
		if json.Unmarshal(got, &received) != nil || len(received.Ranked) != 1 || received.Ranked[0].Value != 3300 || received.ParkedKVBytes != 4<<30 {
			t.Fatalf("partial hint: %s", got)
		}
	}
	wg.Wait()
	if reads == 0 {
		t.Fatal("no complete hint could be read")
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("temporary hints leaked: %v", entries)
	}
}

func TestReadWarmStatus(t *testing.T) {
	path := filepath.Join(t.TempDir(), "status.json")
	want := warmkeeper.Status{BudgetBytes: 50 << 30, PinnedBytes: 20 << 30, Events: []string{"pinned: demand"}, BudgetParts: warmkeeper.BudgetParts{ContainerBudget: 80 << 30, Host: warmkeeper.HostBudgetParts{Fresh: true, MemTotal: 125 << 30, MemAvailable: 38 << 30, SafetyFloor: 8 << 30, Budget: 50 << 30}}}
	data, _ := json.Marshal(want)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	var got warmkeeper.Status
	if json.Unmarshal(readWarmStatus(path), &got) != nil || got.BudgetBytes != want.BudgetBytes || got.PinnedBytes != want.PinnedBytes || got.BudgetParts != want.BudgetParts {
		t.Fatalf("lost keeper measurements: %+v", got)
	}
	_ = os.WriteFile(path, []byte("{"), 0o600)
	if readWarmStatus(path) != nil {
		t.Fatal("reported partial keeper status")
	}
}
