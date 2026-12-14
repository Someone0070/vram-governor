package warmkeeper

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/planner"
	"vram-governor/internal/wsproto"
)

func TestMeasuredBudgetParts(t *testing.T) {
	budget, parts := MeasuredBudget(100*gib, 30*gib, 50*gib, 4*gib, 2*gib)
	if budget != 71*gib || parts.NonCacheWorkingSet != 20*gib || parts.SafetyFloor != 5*gib {
		t.Fatalf("budget=%d parts=%+v", budget, parts)
	}
	budget, _ = MeasuredBudget(100*gib, 0, 0, 100*gib, 16*gib)
	if budget != 0 {
		t.Fatal("negative budget did not saturate")
	}
}

func TestKeeperParkedKVGrowthReleasesLowestValueAndKeepsAlways(t *testing.T) {
	n := newFake(t, map[string]int64{"always": 4 * gib, "high": 10 * gib, "low": 10 * gib})
	n.free = 46 * gib // measured budget = 30 GiB
	hint := filepath.Join(t.TempDir(), "hint.json")
	k := n.keeper(Config{HintPath: hint, Always: []string{"always"}, BudgetBytes: 1})
	n.free = 46 * gib // deprecated input must have no effect
	h := wsproto.WarmHintPayload{At: n.now, Ranked: []planner.RAMPin{{Model: "low", Value: 1}, {Model: "high", Value: 100}}}
	if err := writeFileAtomic(hint, h); err != nil {
		t.Fatal(err)
	}
	n.use(k, "", 3)
	before := k.Status()
	if before.PinnedBytes != 24*gib || before.BudgetBytes != 30*gib {
		t.Fatalf("initial=%+v", before)
	}
	h.At = n.now.Add(time.Second)
	h.ParkedKVBytes = 14 * gib
	if err := writeFileAtomic(hint, h); err != nil {
		t.Fatal(err)
	}
	n.use(k, "", 1)
	after := k.Status()
	if after.BudgetBytes != 16*gib || after.BudgetParts.ParkedKV != 14*gib || !reflect.DeepEqual(pinnedIDs(k), []string{"always", "high"}) || n.closes != 1 {
		t.Fatalf("after=%+v pins=%v closes=%d", after, pinnedIDs(k), n.closes)
	}
	if !strings.Contains(after.LastEvent, "budget") {
		t.Fatalf("missing eviction reason: %+v", after.Events)
	}
	// Always remains the floor under both budget shrink and actual pressure.
	h.At = n.now.Add(time.Second)
	h.ParkedKVBytes = 100 * gib
	_ = writeFileAtomic(hint, h)
	n.use(k, "", 1)
	n.free = 0
	n.use(k, "", 2)
	if !reflect.DeepEqual(pinnedIDs(k), []string{"always"}) {
		t.Fatalf("Always released: %v", pinnedIDs(k))
	}
}

func TestKeeperControllerSilenceFallsBackToLRU(t *testing.T) {
	n := newFake(t, map[string]int64{"old": 10 * gib, "recent": 10 * gib})
	k := n.keeper(Config{BudgetBytes: 12 * gib, HintPath: filepath.Join(t.TempDir(), "hint.json")})
	n.use(k, "old", 1)
	n.use(k, "recent", 1)
	h := wsproto.WarmHintPayload{At: n.now, Ranked: []planner.RAMPin{{Model: "old", Value: 50}, {Model: "recent", Value: 1}}}
	_ = writeFileAtomic(k.cfg.HintPath, h)
	n.use(k, "", 1)
	if !reflect.DeepEqual(pinnedIDs(k), []string{"old"}) {
		t.Fatalf("ranked hint not used: %v", pinnedIDs(k))
	}
	n.now = h.At.Add(5 * time.Minute)
	k.Tick(context.Background())
	if !reflect.DeepEqual(pinnedIDs(k), []string{"recent"}) || k.Status().HintFresh {
		t.Fatalf("no LRU fallback: %+v", k.Status())
	}
}

func TestKeeperRewrittenSymlinkDoesNotRepin(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "weights")
	if err := os.WriteFile(target, []byte("weights"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "model")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	n := newFake(t, map[string]int64{"m": 7})
	k := n.keeper(Config{})
	k.stat = statFile
	k.router = func(context.Context) ([]RouterModel, error) {
		return []RouterModel{{ID: "m", Loaded: true, Files: []string{link}}}, nil
	}
	calls := 0
	k.pin = func(string, func() bool) (Pin, error) { calls++; return &fakePin{n: n, path: target}, nil }
	n.use(k, "m", 1)
	first, err := statFile(link)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	second, err := statFile(link)
	if err != nil {
		t.Fatal(err)
	}
	n.use(k, "m", 1)
	if first.key() != second.key() || calls != 1 || n.closes != 0 {
		t.Fatalf("rewrite repinned: first=%+v second=%+v calls=%d closes=%d", first, second, calls, n.closes)
	}
	// An alias with a different path also shares the same physical pin.
	alias := filepath.Join(dir, "alias")
	if err := os.Link(target, alias); err != nil {
		t.Fatal(err)
	}
	aliasID, err := statFile(alias)
	if err != nil {
		t.Fatal(err)
	}
	if !sameFiles([]FileID{first}, []FileID{aliasID}) {
		t.Fatal("identity includes path")
	}
	k.models["alias"] = &model{ID: "alias", files: []FileID{aliasID}, bytes: 7, present: true}
	k.pinModel(k.models["alias"], n.now)
	if calls != 1 || k.pinnedBytes() != 7 {
		t.Fatalf("physical pin was duplicated: calls=%d bytes=%d", calls, k.pinnedBytes())
	}
	k.release("m", "test alias ownership")
	if n.closes != 0 {
		t.Fatal("released file still referenced by alias")
	}
	k.release("alias", "test last reference")
	if n.closes != 1 {
		t.Fatal("last physical reference not released")
	}
}

func TestKeeperIdentityIncludesDeviceAndIgnoresPath(t *testing.T) {
	a := FileID{Path: "a", Device: 1, Inode: 2, Size: 3, Mtime: 4}
	b := a
	b.Path = "b"
	if !sameFiles([]FileID{a}, []FileID{b}) {
		t.Fatal("path participates in identity")
	}
	b.Device++
	if sameFiles([]FileID{a}, []FileID{b}) {
		t.Fatal("device omitted from identity")
	}
}

// A fresh hint ranks; it does not empty RAM. A recently used model with no
// demand value still stays pinned while the measured budget has room.
func TestKeeperFreshHintStillFillsBudgetByRecency(t *testing.T) {
	n := newFake(t, map[string]int64{"queued": 10 * gib, "idle": 10 * gib})
	k := n.keeper(Config{HintPath: filepath.Join(t.TempDir(), "hint.json")})
	n.use(k, "idle", 1)
	h := wsproto.WarmHintPayload{At: n.now, Ranked: []planner.RAMPin{{Model: "queued", Value: 50}}}
	_ = writeFileAtomic(k.cfg.HintPath, h)
	n.use(k, "queued", 1)
	n.use(k, "", 1)
	if got := pinnedIDs(k); !reflect.DeepEqual(got, []string{"idle", "queued"}) && !reflect.DeepEqual(got, []string{"queued", "idle"}) {
		t.Fatalf("idle model with room was unpinned: %v (budget %d)", got, k.Status().BudgetBytes)
	}
}
