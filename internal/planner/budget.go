package planner

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Resources describes measured headroom, after the controller and other host
// processes have taken their baseline. Zero means unavailable, never unlimited.
type Resources struct {
	MemoryBytes   uint64
	BaselineBytes uint64
	CPUShare      float64
}

// HostResources observes both host and container constraints. Walking ancestors
// handles delegated cgroups and a host with a tighter parent than its leaf.
func HostResources() Resources { r := readResources(os.ReadFile); return availableCPU(r) }
func readResources(read func(string) ([]byte, error)) Resources {
	r := Resources{CPUShare: float64(min(runtime.NumCPU(), runtime.GOMAXPROCS(0)))}
	var stat runtime.MemStats
	runtime.ReadMemStats(&stat)
	r.BaselineBytes = stat.HeapAlloc
	memoryKnown := false
	if b, e := read("/proc/self/status"); e == nil {
		for _, line := range strings.Split(string(b), "\n") {
			f := strings.Fields(line)
			if len(f) > 1 && f[0] == "VmRSS:" {
				r.BaselineBytes, _ = strconv.ParseUint(f[1], 10, 64)
				r.BaselineBytes *= 1024
			}
		}
	}
	parse := func(path string) uint64 {
		b, e := read(path)
		if e != nil {
			return 0
		}
		v, _ := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
		return v
	}
	if b, e := read("/proc/meminfo"); e == nil {
		for _, line := range strings.Split(string(b), "\n") {
			f := strings.Fields(line)
			if len(f) > 1 && f[0] == "MemAvailable:" {
				r.MemoryBytes, _ = strconv.ParseUint(f[1], 10, 64)
				r.MemoryBytes *= 1024
				memoryKnown = true
			}
		}
	}
	roots := []string{"/sys/fs/cgroup"}
	if b, e := read("/proc/self/cgroup"); e == nil {
		for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			f := strings.SplitN(line, ":", 3)
			if len(f) != 3 {
				continue
			}
			if f[1] == "" {
				roots = append(roots, filepath.Join("/sys/fs/cgroup", f[2]))
			} else {
				roots = append(roots, filepath.Join("/sys/fs/cgroup", f[1], f[2]))
				for _, controller := range strings.Split(f[1], ",") {
					if controller == "memory" || controller == "cpu" {
						roots = append(roots, filepath.Join("/sys/fs/cgroup", controller, f[2]))
					}
				}
			}
		}
	}
	constrain := func(limit, used uint64) {
		if limit == 0 {
			return
		}
		headroom := uint64(0)
		if limit > used {
			headroom = limit - used
		}
		if !memoryKnown || headroom < r.MemoryBytes {
			r.MemoryBytes = headroom
		}
		memoryKnown = true
	}
	for _, root := range roots {
		for dir := root; strings.HasPrefix(filepath.ToSlash(dir), "/sys/fs/cgroup"); dir = filepath.Dir(dir) {
			constrain(parse(filepath.Join(dir, "memory.max")), parse(filepath.Join(dir, "memory.current")))
			constrain(parse(filepath.Join(dir, "memory.limit_in_bytes")), parse(filepath.Join(dir, "memory.usage_in_bytes")))
			if b, e := read(filepath.Join(dir, "cpu.max")); e == nil {
				f := strings.Fields(string(b))
				if len(f) == 2 {
					quota, _ := strconv.ParseFloat(f[0], 64)
					period, _ := strconv.ParseFloat(f[1], 64)
					if quota > 0 && period > 0 {
						r.CPUShare = math.Min(r.CPUShare, quota/period)
					}
				}
			}
			if b, e := read(filepath.Join(dir, "cpu.cfs_quota_us")); e == nil {
				quota, _ := strconv.ParseFloat(strings.TrimSpace(string(b)), 64)
				period := parse(filepath.Join(dir, "cpu.cfs_period_us"))
				if quota > 0 && period > 0 {
					r.CPUShare = math.Min(r.CPUShare, quota/float64(period))
				}
			}
			if filepath.ToSlash(dir) == "/sys/fs/cgroup" {
				break
			}
		}
	}
	// A non-Linux replay can still bound allocations by the Go runtime's measured
	// unused mapped heap. Production always takes the stricter host/cgroup value.
	if !memoryKnown {
		if _, e := read("/proc/meminfo"); e != nil {
			r.MemoryBytes = platformAvailableMemory()
			if r.MemoryBytes == 0 {
				r.MemoryBytes = stat.HeapSys - stat.HeapInuse
			}
		}
	}
	return r
}

// PassBudget is shared by candidate generation, disk alternatives and every
// simulation in a pass. It retains no snapshots and creates no goroutines.
type PassBudget struct {
	ctx                              context.Context
	started                          time.Time
	cpuFraction                      float64
	nextMemory                       time.Time
	unitStarted                      time.Time
	unitAlloc                        uint64
	unitPeak                         uint64
	unitInterrupted                  bool
	maxUnitBytes                     uint64
	maxUnitTime                      time.Duration
	deadline                         time.Time
	allocationStart, allocationLimit uint64
	softLimit                        uint64
	peakHeap                         uint64
	curve, recent                    ImprovementCurve
	floorPending                     bool
	exploration                      *ExplorationState
	stopped                          bool
	reason                           string
}

func NewPassBudget(ctx context.Context, window time.Duration, resources Resources) *PassBudget {
	b := BeginMeasuredPass(ctx, resources)
	b.LimitWindow(window)
	return b
}
func BeginMeasuredPass(ctx context.Context, resources Resources) *PassBudget {
	var stat runtime.MemStats
	runtime.ReadMemStats(&stat)
	limit, soft, peak := measuredPassMemory(resources, stat)
	b := &PassBudget{ctx: ctx, started: time.Now(), allocationStart: stat.HeapAlloc, allocationLimit: limit, softLimit: soft, maxUnitBytes: peak}
	// Charge worst-case parallel CPU time against the observed CPU entitlement.
	share := math.Min(1, resources.CPUShare/float64(max(1, runtime.GOMAXPROCS(0))))
	b.cpuFraction = share
	return b
}
func (b *PassBudget) LimitWindow(window time.Duration) {
	if b == nil {
		return
	}
	b.deadline = b.started.Add(time.Duration(float64(window) * b.cpuFraction))
}
func (b *PassBudget) Deadline() time.Time {
	if b == nil {
		return time.Time{}
	}
	return b.deadline
}
func (b *PassBudget) Stop() bool {
	if b == nil {
		return false
	}
	if b.stopped {
		return true
	}
	if b.ctx.Err() != nil {
		b.reason = "cancelled"
	} else if !b.deadline.IsZero() && !time.Now().Before(b.deadline) {
		b.reason = "wall/CPU budget"
	}
	b.stopped = b.reason != ""
	if b.stopped && !b.unitStarted.IsZero() {
		b.unitInterrupted = true
	}
	return b.stopped
}

// Check samples live memory at simulation boundaries; event loops read the clock.
func (b *PassBudget) Check() bool {
	if b == nil {
		return false
	}
	if b.Stop() {
		return true
	}
	now := time.Now()
	if now.Before(b.nextMemory) {
		return false
	}
	var stat runtime.MemStats
	runtime.ReadMemStats(&stat)
	b.peakHeap = max(b.peakHeap, stat.HeapAlloc)
	if !b.unitStarted.IsZero() {
		b.unitPeak = max(b.unitPeak, stat.HeapAlloc)
	}
	cost := max(time.Since(now), ClockResolution())
	remaining := time.Until(b.deadline)
	if remaining > 0 {
		b.nextMemory = time.Now().Add(time.Duration(math.Sqrt(float64(cost) * float64(remaining))))
	}
	processMemory.Lock()
	soft, headroom, known := processMemory.envelope.SoftLimit, processMemory.envelope.Remainder, processMemory.known
	processMemory.Unlock()
	if known {
		b.softLimit = soft
	}
	// No headroom above the measured controller peak means the rest of the
	// cgroup has taken this pass's memory: stop.
	if subtract(stat.HeapAlloc, b.allocationStart) >= b.allocationLimit || (known && (b.maxUnitBytes >= headroom || b.maxUnitBytes >= subtract(soft, subtract(stat.Sys, stat.HeapReleased)))) {
		b.reason = "memory budget"
		b.stopped = true
		b.unitInterrupted = !b.unitStarted.IsZero()
	}
	if !b.stopped && !b.floorPending && b.unitStarted.IsZero() && b.curve.Evaluations > 0 {
		curve := b.curve
		curve.Seconds = time.Since(b.started).Seconds()
		curve.Bytes = subtract(stat.HeapAlloc, b.allocationStart)
		if !curve.worthwhile(b.recent, b.maxUnitTime.Seconds(), b.maxUnitBytes) {
			b.reason = "marginal value"
			b.stopped = true
		}
	}
	if b.stopped && !b.unitStarted.IsZero() {
		b.unitInterrupted = true
	}
	return b.stopped
}
func (b *PassBudget) Reason() string {
	if b == nil {
		return ""
	}
	return b.reason
}
func SearchWithin(s Snapshot, b *PassBudget, baseline ...Plan) Plan {
	if b != nil {
		b.floorPending = true
	}
	if len(baseline) > 0 {
		s.incumbent = &baseline[0]
	}
	for _, p := range s.Candidates {
		if p.Fetch != nil {
			s.incumbent = nil
			break
		}
	}
	if b.Check() {
		p := budgetIncumbent(s)
		if s.incumbent != nil {
			p = *s.incumbent
		}
		p.BudgetStop = b.Reason()
		p.NoSearchReason = b.Reason()
		return p
	}
	s.Placements = append([]Placement(nil), s.Placements...)
	s.Candidates = append([]Placement(nil), s.Candidates...)
	s.budget = b
	for i := range s.Placements {
		s.Placements[i].budget = b
	}
	for i := range s.Candidates {
		s.Candidates[i].budget = b
	}
	p := Search(s)
	p.BudgetStop = b.Reason()
	for i := range p.Holds {
		p.Holds[i].Placement.budget = nil
	}
	return p
}

type budgetContextKey struct{}

func WithPassBudget(ctx context.Context, b *PassBudget) context.Context {
	return context.WithValue(ctx, budgetContextKey{}, b)
}
func BudgetFromContext(ctx context.Context) *PassBudget {
	b, _ := ctx.Value(budgetContextKey{}).(*PassBudget)
	return b
}

var hostCPU struct {
	sync.Mutex
	at          time.Time
	total, idle float64
	usage       float64
}

// Available CPU is the idle share measured between resource observations,
// intersected with the container's remaining entitlement over that interval.
func availableCPU(r Resources) Resources {
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return r
	}
	fields := strings.Fields(strings.SplitN(string(b), "\n", 2)[0])
	if len(fields) < 5 {
		return r
	}
	total, idle := 0.0, 0.0
	for i, f := range fields[1:] {
		v, _ := strconv.ParseFloat(f, 64)
		total += v
		if i == 3 || i == 4 {
			idle += v
		}
	}
	usage := 0.0
	path := "/sys/fs/cgroup/cpu.stat"
	if cg, e := os.ReadFile("/proc/self/cgroup"); e == nil {
		for _, line := range strings.Split(string(cg), "\n") {
			f := strings.SplitN(line, ":", 3)
			if len(f) == 3 && f[1] == "" {
				path = filepath.Join("/sys/fs/cgroup", f[2], "cpu.stat")
				break
			}
		}
	}
	if b, e := os.ReadFile(path); e == nil {
		for _, line := range strings.Split(string(b), "\n") {
			f := strings.Fields(line)
			if len(f) == 2 && f[0] == "usage_usec" {
				usage, _ = strconv.ParseFloat(f[1], 64)
				usage /= 1e6
			}
		}
	}
	now := time.Now()
	hostCPU.Lock()
	defer hostCPU.Unlock()
	if total > hostCPU.total && !hostCPU.at.IsZero() {
		r.CPUShare = math.Min(r.CPUShare, float64(runtime.NumCPU())*(idle-hostCPU.idle)/(total-hostCPU.total))
		if usage >= hostCPU.usage && usage > 0 {
			r.CPUShare = math.Min(r.CPUShare, math.Max(0, r.CPUShare-(usage-hostCPU.usage)/now.Sub(hostCPU.at).Seconds()))
		}
	}
	hostCPU.at, hostCPU.total, hostCPU.idle, hostCPU.usage = now, total, idle, usage
	return r
}

func budgetIncumbent(s Snapshot) Plan {
	p := Plan{Objective: s.Objective.Effective()}
	for _, old := range s.Placements {
		p.Holds = append(p.Holds, Hold{Placement: old})
		p.Actions = append(p.Actions, Action{Kind: "keep", Model: old.Model, To: old.ID, Reason: "budget exhausted; retain observed placement"})
	}
	for _, j := range s.Jobs {
		p.Unplaced = append(p.Unplaced, j.ID)
	}
	return p
}

var measuredClockResolution = func() time.Duration {
	start := time.Now()
	for {
		if elapsed := time.Since(start); elapsed > 0 {
			return elapsed
		}
	}
}()

// ClockResolution is observed from the host clock, rather than a duration floor.
func ClockResolution() time.Duration { return measuredClockResolution }

func KeepWithin(s Snapshot, b *PassBudget) Plan {
	if b.Check() {
		return budgetIncumbent(s)
	}
	s.budget = b
	s.Placements = append([]Placement(nil), s.Placements...)
	s.Candidates = append([]Placement(nil), s.Candidates...)
	for i := range s.Placements {
		s.Placements[i].budget = b
	}
	for i := range s.Candidates {
		s.Candidates[i].budget = b
	}
	p := Keep(s)
	for i := range p.Holds {
		p.Holds[i].Placement.budget = nil
	}
	return p
}

// StartUnit reserves the largest measured evaluation seen in this pass before
// starting another one. A unit cannot spend all remaining controller headroom.
func (b *PassBudget) StartUnit() bool {
	if b == nil {
		return true
	}
	b.nextMemory = time.Time{}
	if b.Check() {
		return false
	}
	var stat runtime.MemStats
	runtime.ReadMemStats(&stat)
	if b.maxUnitBytes > b.MemoryRemaining() {
		b.stopped = true
		b.reason = "memory budget"
		return false
	}
	if !b.deadline.IsZero() && time.Until(b.deadline) < b.maxUnitTime {
		b.stopped = true
		b.reason = "wall/CPU budget"
		return false
	}
	b.unitStarted = time.Now()
	b.unitAlloc, b.unitPeak = stat.HeapAlloc, stat.HeapAlloc
	b.unitInterrupted = false
	return true
}
func (b *PassBudget) FinishUnit() {
	if b == nil {
		return
	}
	var stat runtime.MemStats
	runtime.ReadMemStats(&stat)
	b.peakHeap = max(b.peakHeap, stat.HeapAlloc)
	b.maxUnitBytes = max(b.maxUnitBytes, subtract(max(b.unitPeak, stat.HeapAlloc), b.unitAlloc))
	processMemory.Lock()
	processMemory.evaluation = max(processMemory.evaluation, b.maxUnitBytes)
	processMemory.Unlock()
	b.maxUnitTime = max(b.maxUnitTime, time.Since(b.unitStarted))
	b.unitStarted = time.Time{}
	b.nextMemory = time.Time{}
	b.Check()
}

func (b *PassBudget) MemoryRemaining() uint64 {
	if b == nil {
		return HostResources().MemoryBytes
	}
	var stat runtime.MemStats
	runtime.ReadMemStats(&stat)
	remaining := subtract(b.allocationLimit, subtract(stat.HeapAlloc, b.allocationStart))
	processMemory.Lock()
	defer processMemory.Unlock()
	if processMemory.known {
		e := processMemory.envelope
		remaining = min(remaining, e.Remainder, subtract(e.SoftLimit, subtract(stat.Sys, stat.HeapReleased)))
	}
	return remaining
}

// AllocationCeiling exposes the live heap growth cap, not cumulative allocation.
func (b *PassBudget) AllocationCeiling() uint64 { return b.allocationLimit }

func (b *PassBudget) PeakEvaluationBytes() uint64 { return b.maxUnitBytes }
func (b *PassBudget) PeakHeapBytes() uint64       { return b.peakHeap }
