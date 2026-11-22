package planner

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"testing"
)

func TestMemoryEnvelopeCgroup(t *testing.T) {
	files := map[string]string{
		"/proc/meminfo":                 "MemTotal: 8388608 kB\n",
		"/proc/self/status":             "VmRSS: 131072 kB\n",
		"/proc/self/cgroup":             "0::/controller\n",
		"/sys/fs/cgroup/memory.max":     "4294967296",
		"/sys/fs/cgroup/memory.current": "1610612736",
	}
	read := func(p string) ([]byte, error) {
		v, ok := files[filepath.ToSlash(p)]
		if !ok {
			return nil, os.ErrNotExist
		}
		return []byte(v), nil
	}
	outside, eval := uint64(128<<20), uint64(4<<20)
	e, ok := DeriveMemoryEnvelope(read, outside, eval)
	if !ok || e.Other != (1536-128)<<20 || e.SoftLimit != 2688<<20 || e.Remainder != 2560<<20 {
		t.Fatalf("%+v known=%v", e, ok)
	}
	if e.Allocation >= e.Remainder || e.Allocation+e.RSS > e.SoftLimit {
		t.Fatal(e)
	}
	files["/sys/fs/cgroup/controller/memory.max"] = "2147483648"
	files["/sys/fs/cgroup/controller/memory.current"] = "1610612736"
	e, _ = DeriveMemoryEnvelope(read, outside, eval)
	if e.SoftLimit != 640<<20 || e.Remainder != 512<<20 {
		t.Fatal("parent/leaf constraint lost", e)
	}
	files["/sys/fs/cgroup/controller/memory.current"] = "2147483648"
	e, _ = DeriveMemoryEnvelope(read, outside, eval)
	if e.Remainder != 0 || e.Allocation != 0 {
		t.Fatal("exhausted limit widened", e)
	}
	delete(files, "/sys/fs/cgroup/controller/memory.max")
	delete(files, "/sys/fs/cgroup/controller/memory.current")
	files["/sys/fs/cgroup/memory.max"] = "max"
	e, _ = DeriveMemoryEnvelope(read, outside, eval)
	if e.Capacity != 8<<30 || e.SoftLimit != (8192-1408)<<20 {
		t.Fatal("unlimited did not use MemTotal", e)
	}
}

func TestMemoryPeakReducesPassAllowance(t *testing.T) {
	files := map[string]string{"/proc/meminfo": "MemTotal: 4194304 kB\n", "/proc/self/status": "VmRSS: 131072 kB\n", "/sys/fs/cgroup/memory.max": "4294967296", "/sys/fs/cgroup/memory.current": "1610612736"}
	read := func(p string) ([]byte, error) {
		v, ok := files[filepath.ToSlash(p)]
		if !ok {
			return nil, os.ErrNotExist
		}
		return []byte(v), nil
	}
	a, _ := DeriveMemoryEnvelope(read, 128<<20, 1<<20)
	b, _ := DeriveMemoryEnvelope(read, 128<<20, 100<<20)
	c, _ := DeriveMemoryEnvelope(read, 256<<20, 100<<20)
	if a.Allocation <= b.Allocation || b.Allocation <= c.Allocation {
		t.Fatal(a, b, c)
	}
}

func TestMemoryRefreshExcludesPlanningAndStopsOnShrink(t *testing.T) {
	processMemory.Lock()
	oldOutside, oldEvaluation, oldEnvelope, oldKnown := processMemory.outside, processMemory.evaluation, processMemory.envelope, processMemory.known
	processMemory.outside = 0
	processMemory.evaluation = 0
	processMemory.known = false
	processMemory.Unlock()
	oldLimit := debug.SetMemoryLimit(-1)
	defer func() {
		debug.SetMemoryLimit(oldLimit)
		processMemory.Lock()
		processMemory.outside, processMemory.evaluation, processMemory.envelope, processMemory.known = oldOutside, oldEvaluation, oldEnvelope, oldKnown
		processMemory.Unlock()
	}()
	files := map[string]string{"/proc/self/status": "VmRSS: 131072 kB\n", "/sys/fs/cgroup/memory.max": "4294967296", "/sys/fs/cgroup/memory.current": "1610612736"}
	read := func(p string) ([]byte, error) {
		v, ok := files[filepath.ToSlash(p)]
		if !ok {
			return nil, os.ErrNotExist
		}
		return []byte(v), nil
	}
	first, known := refreshMemoryLimit(read, debug.SetMemoryLimit)
	if !known || debug.SetMemoryLimit(-1) != int64(first.SoftLimit) {
		t.Fatal("soft runtime limit not applied", first)
	}
	processMemory.Lock()
	processMemory.active++
	processMemory.Unlock()
	defer func() { processMemory.Lock(); processMemory.active--; processMemory.Unlock() }()
	files["/proc/self/status"] = "VmRSS: 262144 kB\n"
	second, _ := refreshMemoryLimit(read, debug.SetMemoryLimit)
	if second.OutsidePeak != first.OutsidePeak {
		t.Fatal("planning inflated the outside peak", first, second)
	}
	b := BeginMeasuredPass(context.Background(), Resources{MemoryBytes: first.Allocation, CPUShare: float64(runtime.GOMAXPROCS(0))})
	files["/sys/fs/cgroup/memory.current"] = "4294967296"
	files["/proc/self/status"] = "VmRSS: 131072 kB\n"
	third, _ := refreshMemoryLimit(read, func(v int64) int64 { return v })
	if third.Remainder != 0 || !b.Check() || b.Reason() != "memory budget" {
		t.Fatal("active pass ignored tighter refresh", third, b.Reason())
	}
}

// The page cache in memory.current is reclaimable and must not shrink the
// controller's soft limit (LB, 2026-11-22: 7.1 of 8.5 GB was file cache and
// the limit fell to the heap size, so the GC ran continuously).
func TestMemoryEnvelopeIgnoresReclaimablePageCache(t *testing.T) {
	files := map[string]string{
		"/proc/meminfo":                 "MemTotal: 8388608 kB\n",
		"/proc/self/status":             "VmRSS: 204800 kB\n",
		"/proc/self/cgroup":             "0::/controller\n",
		"/sys/fs/cgroup/memory.max":     "max",
		"/sys/fs/cgroup/memory.current": "8513789952",
		"/sys/fs/cgroup/memory.stat":    "anon 962969600\nfile 7304269824\nshmem 164855808\ninactive_file 711778304\nactive_file 6427594752\n",
	}
	read := func(p string) ([]byte, error) {
		v, ok := files[filepath.ToSlash(p)]
		if !ok {
			return nil, os.ErrNotExist
		}
		return []byte(v), nil
	}
	e, ok := DeriveMemoryEnvelope(read, 0, 0)
	if !ok || e.SoftLimit < 6<<30 {
		t.Fatalf("soft limit %d MiB still counts the page cache: %+v", e.SoftLimit>>20, e)
	}
}
