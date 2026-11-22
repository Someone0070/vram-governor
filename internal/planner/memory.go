package planner

import (
	"context"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"
)

// MemoryEnvelope reserves the measured outside-planning RSS peak for the rest
// of the controller, independently of other processes in the same cgroup.
type MemoryEnvelope struct {
	Capacity, Current, RSS, Other, OutsidePeak, SoftLimit, Remainder, EvaluationPeak, Allocation uint64
}

func subtract(a, b uint64) uint64 {
	if b >= a {
		return 0
	}
	return a - b
}

// reclaimableFileBytes is a cgroup's file-backed page cache (active and
// inactive file LRUs) from memory.stat; 0 when unreadable.
func reclaimableFileBytes(read func(string) ([]byte, error), dir string) uint64 {
	b, err := read(filepath.Join(dir, "memory.stat"))
	if err != nil {
		return 0
	}
	var total uint64
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) == 2 &&(f[0] == "active_file" || f[0] == "inactive_file") {
			if v, err := strconv.ParseUint(f[1], 10, 64); err == nil {
				total += v
			}
		}
	}
	return total
}

// DeriveMemoryEnvelope reads injectable proc/cgroup observations for replay.
func DeriveMemoryEnvelope(read func(string) ([]byte, error), outside, evaluation uint64) (MemoryEnvelope, bool) {
	var e MemoryEnvelope
	number := func(path string) (uint64, bool) {
		b, err := read(path)
		if err != nil {
			return 0, false
		}
		v, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
		return v, err == nil
	}
	if b, err := read("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			f := strings.Fields(line)
			if len(f) > 1 && f[0] == "VmRSS:" {
				e.RSS, _ = strconv.ParseUint(f[1], 10, 64)
				e.RSS *= 1024
			}
		}
	}
	var total uint64
	if b, err := read("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			f := strings.Fields(line)
			if len(f) > 1 && f[0] == "MemTotal:" {
				total, _ = strconv.ParseUint(f[1], 10, 64)
				total *= 1024
			}
		}
	}
	roots := []string{"/sys/fs/cgroup"}
	if b, err := read("/proc/self/cgroup"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			f := strings.SplitN(line, ":", 3)
			if len(f) == 3 && f[1] == "" {
				roots = append(roots, filepath.Join("/sys/fs/cgroup", f[2]))
			}
		}
	}
	known := false
	for _, root := range roots {
		for dir := root; strings.HasPrefix(filepath.ToSlash(dir), "/sys/fs/cgroup"); dir = filepath.Dir(dir) {
			current, ok := number(filepath.Join(dir, "memory.current"))
			limit, limited := number(filepath.Join(dir, "memory.max"))
			if !limited {
				raw, err := read(filepath.Join(dir, "memory.max"))
				if err == nil && strings.TrimSpace(string(raw)) == "max" {
					limit = total
					limited = total > 0
				}
			}
			if ok && limited {
				// memory.current includes the page cache (Postgres data files on
				// the LB: 7.1 of 8.5 GB). The kernel reclaims it under pressure;
				// counting it as "other" set a 290 MB soft limit at the heap size
				// and the GC ran ~50 times a second, half the controller's CPU
				// (2026-11-22). active/inactive_file exclude shmem.
				current = subtract(current, reclaimableFileBytes(read, dir))
				other := subtract(current, e.RSS)
				available := subtract(limit, other)
				if !known || available < subtract(e.Capacity, e.Other) {
					e.Capacity, e.Current, e.Other = limit, current, other
				}
				known = true
			}
			if filepath.ToSlash(dir) == "/sys/fs/cgroup" {
				break
			}
		}
	}
	if !known {
		return e, false
	}
	e.OutsidePeak = outside
	e.EvaluationPeak = evaluation
	// Go's soft limit is this process's whole share of the cgroup. Setting it to
	// the share minus the outside peak put it below the controller's normal
	// footprint, so the GC ran continuously and the planner got nothing.
	e.SoftLimit = subtract(e.Capacity, e.Other)
	// The planner may use what is left above the larger of the measured
	// outside-planning peak and the current footprint (counted once, not twice).
	e.Remainder = subtract(e.SoftLimit, max(outside, e.RSS))
	// Allocation reports usable live headroom after reserving the next largest
	// observed evaluation. It is not a quota on cumulative allocation churn.
	e.Allocation = subtract(e.Remainder, evaluation)
	return e, true
}

var processMemory struct {
	sync.Mutex
	active              int
	outside, evaluation uint64
	envelope            MemoryEnvelope
	known               bool
	log                 *slog.Logger
	cadence             time.Duration
	outsideWindow       outsideMemoryWindow
	logged              MemoryEnvelope
	loggedAt            time.Time
}

// RefreshMemoryLimit is also called at every pass boundary. Samples taken while
// planning never inflate the outside-planning peak. Only recent scalar samples survive.
func RefreshMemoryLimit() (MemoryEnvelope, bool) {
	return refreshMemoryLimit(os.ReadFile, debug.SetMemoryLimit)
}

func refreshMemoryLimit(read func(string) ([]byte, error), set func(int64) int64) (MemoryEnvelope, bool) {
	return refreshMemoryLimitAt(read, set, time.Now())
}

func refreshMemoryLimitAt(read func(string) ([]byte, error), set func(int64) int64, now time.Time) (MemoryEnvelope, bool) {
	processMemory.Lock()
	defer processMemory.Unlock()
	probe, known := DeriveMemoryEnvelope(read, processMemory.outside, processMemory.evaluation)
	if !known {
		return probe, false
	}
	if processMemory.active == 0 {
		processMemory.outside = processMemory.outsideWindow.observe(now, max(processMemory.cadence, ClockResolution()), probe.RSS, processMemory.evaluation)
	}
	e, _ := DeriveMemoryEnvelope(read, processMemory.outside, processMemory.evaluation)
	if !processMemory.known || e.SoftLimit != processMemory.envelope.SoftLimit {
		// A zero reserve is still a ceiling: it must never become Go's unlimited sentinel.
		set(int64(min(uint64(math.MaxInt64), e.SoftLimit)))
	}
	// Compare to the last logged envelope, so sub-evaluation changes accumulate.
	// Log the first envelope and material changes only: the refresh cadence is
	// about a second, so logging per cadence produced ~1.5 lines/s of noise.
	if processMemory.log != nil && (processMemory.loggedAt.IsZero() || envelopeChanged(processMemory.logged, e)) {
		processMemory.log.Info("controller memory envelope", "capacity_bytes", e.Capacity, "other_bytes", e.Other, "rss_bytes", e.RSS, "outside_peak_bytes", e.OutsidePeak, "soft_limit_bytes", e.SoftLimit, "planner_remainder_bytes", e.Remainder, "evaluation_peak_bytes", e.EvaluationPeak, "planner_allocation_bytes", e.Allocation)
		processMemory.logged, processMemory.loggedAt = e, now
	}
	processMemory.envelope = e
	processMemory.known = true
	return e, true
}

// MonitorMemory sets the limit synchronously at startup. Its refresh period is
// the controller's existing observation cadence, supplied by the caller.
func MonitorMemory(ctx context.Context, cadence time.Duration, log *slog.Logger) {
	processMemory.Lock()
	processMemory.log = log
	processMemory.cadence = max(cadence, ClockResolution())
	processMemory.Unlock()
	RefreshMemoryLimit()
	go func() {
		timer := time.NewTicker(max(cadence, ClockResolution()))
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				RefreshMemoryLimit()
			}
		}
	}()
}

// EnterPlanning excludes search RSS from baseline measurements. The caller must
// defer the returned release across snapshot construction and journal scoring.
func EnterPlanning() func() {
	RefreshMemoryLimit()
	processMemory.Lock()
	processMemory.active++
	processMemory.Unlock()
	return func() { processMemory.Lock(); processMemory.active--; processMemory.Unlock() }
}
func measuredPassMemory(resources Resources, stat runtime.MemStats) (uint64, uint64, uint64) {
	processMemory.Lock()
	defer processMemory.Unlock()
	if !processMemory.known {
		return resources.MemoryBytes, 0, processMemory.evaluation
	}
	e := processMemory.envelope
	managed := subtract(stat.Sys, stat.HeapReleased)
	remainder := min(e.Remainder, subtract(e.SoftLimit, managed))
	return min(resources.MemoryBytes, remainder), e.SoftLimit, processMemory.evaluation
}
