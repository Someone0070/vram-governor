package warmkeeper

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/planner"
	"vram-governor/internal/wsproto"
)

func TestHostBudgetTerms(t *testing.T) {
	for _, tc := range []struct {
		name                                                                  string
		total, available, pinned, arc, arcMin, parked, container, want, floor int64
	}{
		{"host tighter", 125 * gib, 20 * gib, 40 * gib, 0, 0, 4 * gib, 100 * gib, 40 * gib, 16 * gib},
		{"container tighter", 125 * gib, 80 * gib, 10 * gib, 0, 0, 0, 30 * gib, 74 * gib, 16 * gib},
		{"ARC reclaimable", 125 * gib, 20 * gib, 40 * gib, 16 * gib, 4 * gib, 4 * gib, 100 * gib, 52 * gib, 16 * gib},
		{"ARC credited before container minimum", 125 * gib, 120 * gib, 0, 16 * gib, 4 * gib, 0, 84 * gib, 116 * gib, 16 * gib},
		{"ARC below minimum", 125 * gib, 20 * gib, 40 * gib, 2 * gib, 4 * gib, 4 * gib, 100 * gib, 40 * gib, 16 * gib},
		{"percentage floor", 200 * gib, 20 * gib, 40 * gib, 0, 0, 4 * gib, 100 * gib, 32 * gib, 24 * gib},
		{"saturates", 125 * gib, 0, 0, 0, 0, 4 * gib, 100 * gib, 0, 16 * gib},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newFake(t, nil)
			k := n.keeper(Config{})
			k.hostMem = func() (HostMemory, error) {
				return HostMemory{Updated: n.now, MemTotal: tc.total, MemAvailable: tc.available, ARCSize: tc.arc, ARCMin: tc.arcMin}, nil
			}
			p := k.hostBudget(tc.container, tc.pinned, tc.parked)
			if !p.Fresh || p.Budget != tc.want || p.SafetyFloor != tc.floor || p.ARCReclaimable != max(0, tc.arc-tc.arcMin) || p.CurrentPinned != tc.pinned || p.ParkedKV != tc.parked {
				t.Fatalf("host terms: %+v", p)
			}
		})
	}
}

func TestHostMemoryFileFallback(t *testing.T) {
	for _, mode := range []string{"fresh", "boundary", "missing", "stale timestamp", "stale file", "future", "malformed", "invalid sizes"} {
		t.Run(mode, func(t *testing.T) {
			n := newFake(t, nil)
			path := filepath.Join(t.TempDir(), "meminfo.json")
			k := n.keeper(Config{HostMeminfoPath: path})
			sample := HostMemory{Updated: n.now, MemTotal: 125 * gib, MemAvailable: 20 * gib}
			switch mode {
			case "boundary":
				sample.Updated = n.now.Add(-10 * time.Second)
			case "stale timestamp":
				sample.Updated = n.now.Add(-10*time.Second - time.Nanosecond)
			case "future":
				sample.Updated = n.now.Add(time.Minute)
			case "invalid sizes":
				sample.MemAvailable = 126 * gib
			}
			if mode != "missing" {
				if err := writeFileAtomic(path, sample); err != nil {
					t.Fatal(err)
				}
				if mode == "malformed" {
					if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				modified := n.now
				if mode == "stale file" {
					modified = modified.Add(-11 * time.Second)
				}
				if err := os.Chtimes(path, modified, modified); err != nil {
					t.Fatal(err)
				}
			}
			k.hostMem = func() (HostMemory, error) { return readHostMemory(path, n.now) }
			var logs bytes.Buffer
			k.log = slog.New(slog.NewTextHandler(&logs, nil))
			for i := 0; i < 3; i++ {
				if err := k.measure(n.avail()); err != nil {
					t.Fatal(err)
				}
			}
			fresh := mode == "fresh" || mode == "boundary"
			want := int64(52 * gib) // container 100 - 16 floor - 32 reserve
			if fresh {
				want = 4 * gib
			}
			if k.budget != want || k.parts.Host.Fresh != fresh || k.parts.ContainerBudget != 84*gib {
				t.Fatalf("budget=%d parts=%+v", k.budget, k.parts)
			}
			wantLogs := 1
			if fresh {
				wantLogs = 0
			}
			if strings.Count(logs.String(), "host memory unavailable") != wantLogs {
				t.Fatalf("logs: %s", logs.String())
			}
			if !fresh && (k.parts.Host.FallbackReserve != 32*gib || k.parts.Host.FallbackReason == "") {
				t.Fatalf("fallback: %+v", k.parts.Host)
			}
		})
	}
}

func TestHostFallbackReserveConfigAndSaturation(t *testing.T) {
	for _, reserve := range []int64{4 * gib, 200 * gib} {
		n := newFake(t, nil)
		k := n.keeper(Config{HostReserveBytes: reserve})
		k.hostMem = func() (HostMemory, error) { return HostMemory{}, errors.New("offline") }
		if err := k.measure(n.avail()); err != nil {
			t.Fatal(err)
		}
		if k.budget != max(0, 84*gib-reserve) {
			t.Fatalf("reserve=%d budget=%d", reserve, k.budget)
		}
	}
}

func TestHostBudgetReleasesLowestValueInSameTick(t *testing.T) {
	n := newFake(t, map[string]int64{"always": 4 * gib, "high": 10 * gib, "middle": 10 * gib, "low": 10 * gib})
	k := n.keeper(Config{Always: []string{"always"}, HintPath: filepath.Join(t.TempDir(), "hint.json")})
	hint := wsproto.WarmHintPayload{At: n.now, Ranked: []planner.RAMPin{{Model: "high", Value: 100}, {Model: "middle", Value: 10}, {Model: "low", Value: 1}}}
	if err := writeFileAtomic(k.cfg.HintPath, hint); err != nil {
		t.Fatal(err)
	}
	n.use(k, "", 4)
	if k.pinnedBytes() != 34*gib {
		t.Fatalf("initial pins: %v", pinnedIDs(k))
	}
	// Parked KV makes the host target 14 GiB despite raw available > floor.
	hint.At = n.now
	hint.ParkedKVBytes = 22 * gib
	if err := writeFileAtomic(k.cfg.HintPath, hint); err != nil {
		t.Fatal(err)
	}
	k.hostMem = func() (HostMemory, error) {
		return HostMemory{Updated: n.now, MemTotal: 125 * gib, MemAvailable: 18 * gib}, nil
	}
	before := len(k.events)
	n.use(k, "", 1)
	if !reflect.DeepEqual(pinnedIDs(k), []string{"always", "high"}) || n.closes != 2 {
		t.Fatalf("pins=%v closes=%d", pinnedIDs(k), n.closes)
	}
	events := k.events[before:]
	if len(events) != 2 || !strings.Contains(events[0], "released low:") || !strings.Contains(events[1], "released middle:") {
		t.Fatalf("release order: %v", events)
	}
	if k.budget != 14*gib || k.Status().BudgetParts.Host.CurrentPinned != 34*gib {
		t.Fatalf("status: %+v", k.Status())
	}
}

func TestHostPressureAlwaysProtection(t *testing.T) {
	for _, available := range []int64{16 * gib, 15 * gib} {
		t.Run(human(available), func(t *testing.T) {
			n := newFake(t, map[string]int64{"always": 4 * gib, "other": 4 * gib})
			k := n.keeper(Config{Always: []string{"always"}, HintPath: filepath.Join(t.TempDir(), "hint.json")})
			n.use(k, "other", 2)
			if k.pinnedBytes() != 8*gib {
				t.Fatal("initial pins")
			}
			// Force budget to zero; protect Always at the floor, release it below.
			if err := writeFileAtomic(k.cfg.HintPath, wsproto.WarmHintPayload{At: n.now, ParkedKVBytes: 100 * gib}); err != nil {
				t.Fatal(err)
			}
			k.hostMem = func() (HostMemory, error) {
				return HostMemory{Updated: n.now, MemTotal: 125 * gib, MemAvailable: available}, nil
			}
			before := len(k.events)
			n.use(k, "", 1)
			if k.pins["other"] != nil || (k.pins["always"] != nil) != (available == 16*gib) {
				t.Fatalf("pins=%v", pinnedIDs(k))
			}
			if !strings.Contains(k.events[before], "released other:") {
				t.Fatalf("order: %v", k.events[before:])
			}
		})
	}
}

func TestHostAdmissionConstrainsAlwaysAndAbortsMidPin(t *testing.T) {
	for _, mode := range []string{"always too big", "host shrinks", "file expires"} {
		t.Run(mode, func(t *testing.T) {
			n := newFake(t, map[string]int64{"always": 10 * gib})
			k := n.keeper(Config{Always: []string{"always"}})
			available := int64(30 * gib)
			offline := false
			if mode == "always too big" {
				available = 12 * gib
			}
			k.hostMem = func() (HostMemory, error) {
				if offline {
					return HostMemory{}, errors.New("expired")
				}
				return HostMemory{Updated: n.now, MemTotal: 125 * gib, MemAvailable: available}, nil
			}
			calls := 0
			n.onChunk = func() {
				calls++
				if mode == "host shrinks" {
					available = 5 * gib
				}
				if mode == "file expires" {
					offline = true
					n.free = 40 * gib
				}
			}
			n.use(k, "", 1)
			if len(k.pins) != 0 || len(n.locked) != 0 {
				t.Fatalf("unsafe pin: %v", pinnedIDs(k))
			}
			if mode == "always too big" && calls != 0 {
				t.Fatal("started inadmissible Always pin")
			}
			if mode != "always too big" && !k.pressure["always"].until.After(n.now) {
				t.Fatal("aborted pin missing cooldown")
			}
		})
	}
}

// File mtime and content freshness are both checked after atomic replacement.
func TestHostFileDrivesTickAndStatus(t *testing.T) {
	n := newFake(t, map[string]int64{"a": 20 * gib})
	path := filepath.Join(t.TempDir(), "meminfo.json")
	k := n.keeper(Config{HostMeminfoPath: path})
	k.hostMem = func() (HostMemory, error) { return readHostMemory(path, n.now) }
	sample := HostMemory{Updated: n.now, MemTotal: 125 * gib, MemAvailable: 26 * gib, ARCSize: 8 * gib, ARCMin: 4 * gib}
	if err := writeFileAtomic(path, sample); err != nil {
		t.Fatal(err)
	}
	k.Tick(context.Background())
	st := k.Status()
	if st.BudgetBytes != 14*gib || !st.BudgetParts.Host.Fresh || st.BudgetParts.Host.ARCReclaimable != 4*gib {
		t.Fatalf("status=%+v", st)
	}
}

func TestHostPinDoesNotDoubleChargeInFlightPages(t *testing.T) {
	n := newFake(t, map[string]int64{"a": 10 * gib})
	k := n.keeper(Config{})
	available := int64(26 * gib) // exactly enough for file + host floor
	k.hostMem = func() (HostMemory, error) {
		return HostMemory{Updated: n.now, MemTotal: 125 * gib, MemAvailable: available}, nil
	}
	n.onChunk = func() { available -= 3 * gib }
	n.use(k, "a", 1)
	if k.pins["a"] == nil || available != 17*gib {
		t.Fatalf("in-flight pages charged twice: pins=%v available=%d", pinnedIDs(k), available)
	}
}

func TestEffectiveBudgetIsMinimum(t *testing.T) {
	for _, hostAvailable := range []int64{20 * gib, 100 * gib} {
		n := newFake(t, nil)
		k := n.keeper(Config{})
		k.hostMem = func() (HostMemory, error) {
			return HostMemory{Updated: n.now, MemTotal: 125 * gib, MemAvailable: hostAvailable}, nil
		}
		if err := k.measure(n.avail()); err != nil {
			t.Fatal(err)
		}
		want := min(84*gib, hostAvailable-16*gib)
		if k.budget != want || k.parts.ContainerBudget != 84*gib || k.parts.Host.Budget != hostAvailable-16*gib {
			t.Fatalf("parts=%+v budget=%d", k.parts, k.budget)
		}
	}
}
