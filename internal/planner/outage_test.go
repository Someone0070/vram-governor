package planner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestOutageMeasuredResourceBudgetReturnsValidPlan(t *testing.T) {
	s := sixCards(70)
	for _, resources := range []Resources{{MemoryBytes: 0, CPUShare: 1}, {MemoryBytes: 1 << 30, CPUShare: 0}} {
		b := NewPassBudget(context.Background(), time.Second, resources)
		p := SearchWithin(s, b)
		if p.BudgetStop == "" || len(p.Assignments)+len(p.Unplaced) != len(s.Jobs) {
			t.Fatalf("invalid budget plan: %+v", p)
		}
		if len(p.Actions) > 0 {
			t.Fatal("cold budget stop invented actions")
		}
	}
	p := SearchWithBudget(s, 1)
	if p.Evaluations != 1 || len(p.Assignments)+len(p.Unplaced) != len(s.Jobs) {
		t.Fatal("evaluation stop lost best valid plan", p)
	}
}
func TestOutageEachActionExplainsItsOwnPrediction(t *testing.T) {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a"}, {ID: "b"}}}}}
	for i, model := range []string{"short", "long"} {
		p := Placement{ID: model, NodeID: "n", Model: model, Cards: []string{string(rune('a' + i))}, Slots: 1, Context: 10000, DecodeTPS: 10, LoadSeconds: 1}
		s.Placements = append(s.Placements, p)
		s.Candidates = append(s.Candidates, p)
		s.Jobs = append(s.Jobs, Job{ID: model, Model: model, OutputTokens: float64((i + 1) * 100)})
	}
	before := Keep(s)
	p := Search(s)
	for _, a := range p.Actions {
		x, y := actionPredictions(s, before, p, a)
		text := fmt.Sprintf("own work expected %.3f s vs keep %.3f s", y.ExpectedCost, x.ExpectedCost)
		if !strings.Contains(a.Reason, text) {
			t.Fatal(a.Reason, text)
		}
	}
	for _, a := range p.Actions {
		if a.Model == "short" && strings.Contains(a.Reason, "own work expected 20.000 s") {
			t.Fatal("short action reported whole-plan duration")
		}
	}
}
func TestOutageMovesAlwaysHaveDestinations(t *testing.T) {
	s := sixCards(200)
	s.Placements = []Placement{s.Candidates[1]}
	s.Jobs[0].Running = true
	s.Jobs[0].PlacementID = s.Placements[0].ID
	p := Search(s)
	moves := 0
	for _, a := range p.Actions {
		if a.Kind == "park-and-move" {
			moves++
			if a.To == "" {
				t.Fatal("empty move destination", a)
			}
		}
	}
	if moves == 0 {
		t.Fatal("fixture did not exercise a move")
	}
	gs := []group{{model: s.Jobs[0].Model, jobs: s.Jobs}}
	dropped := evaluate(s, gs, []Placement{{}})
	for _, a := range dropped.Actions {
		if a.Kind == "park-and-move" && a.To == "" {
			t.Fatal(a)
		}
	}
}

func TestOutageResourcesRespectTighterParentAndZeroHeadroom(t *testing.T) {
	files := map[string]string{
		"/proc/meminfo":                            "MemAvailable: 8192 kB\n",
		"/proc/self/status":                        "VmRSS: 512 kB\n",
		"/proc/self/cgroup":                        "0::/controller\n",
		"/sys/fs/cgroup/memory.max":                "4194304",
		"/sys/fs/cgroup/memory.current":            "2097152",
		"/sys/fs/cgroup/controller/memory.max":     "8388608",
		"/sys/fs/cgroup/controller/memory.current": "1048576",
		"/sys/fs/cgroup/controller/cpu.max":        "50000 100000",
	}
	read := func(p string) ([]byte, error) {
		v, ok := files[filepath.ToSlash(p)]
		if !ok {
			return nil, os.ErrNotExist
		}
		return []byte(v), nil
	}
	r := readResources(read)
	if r.MemoryBytes != 2097152 || r.BaselineBytes != 524288 || r.CPUShare != .5 {
		t.Fatal(r)
	}
	files["/sys/fs/cgroup/controller/memory.current"] = "8388608"
	if r = readResources(read); r.MemoryBytes != 0 {
		t.Fatal("zero headroom was widened", r)
	}
}

type outageCountingContext struct{ calls, stop int }

func (c *outageCountingContext) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c *outageCountingContext) Done() <-chan struct{}       { return nil }
func (c *outageCountingContext) Value(any) any               { return nil }
func (c *outageCountingContext) Err() error {
	c.calls++
	if c.stop > 0 && c.calls >= c.stop {
		return context.Canceled
	}
	return nil
}
func TestOutageInterruptedSearchReturnsCompletedIncumbent(t *testing.T) {
	s := sixCards(70)
	resources := Resources{MemoryBytes: 1 << 30, CPUShare: float64(runtime.GOMAXPROCS(0))}
	probe := &outageCountingContext{}
	full := SearchWithin(s, NewPassBudget(probe, time.Hour, resources))
	if len(full.Unplaced) > 0 {
		t.Fatal(full)
	}
	interrupted := &outageCountingContext{stop: probe.calls / 2}
	p := SearchWithin(s, NewPassBudget(interrupted, time.Hour, resources))
	if p.BudgetStop != "cancelled" || len(p.Assignments)+len(p.Unplaced) != len(s.Jobs) {
		t.Fatal("invalid interrupted plan", p)
	}
	for _, a := range p.Actions {
		if a.Kind == "park-and-move" && a.To == "" {
			t.Fatal(a)
		}
	}
}

func TestOutageReplicaCostCacheMatchesExactDrain(t *testing.T) {
	s := Canonical(sixCards(70))
	selected := s.Candidates[1:]
	exact := assignReplicas(s, selected)
	s.replicaCosts = newReplicaCosts(s.Jobs)
	for i := 0; i < 2; i++ {
		p := assignReplicas(s, selected)
		if !reflect.DeepEqual(exact, p) {
			t.Fatal("cached insertion changed timeline")
		}
	}
	if len(s.replicaCosts.costs) == 0 {
		t.Fatal("cache was not exercised")
	}
	s.Jobs[0].PromptByPlacement = map[string]float64{"left": 0}
	if newReplicaCosts(s.Jobs).uniform[s.Jobs[0].Model] {
		t.Fatal("cache-affine job treated as interchangeable")
	}
}

func TestOutageResourcesRespectCombinedV1CPUControllers(t *testing.T) {
	files := map[string]string{
		"/proc/meminfo":     "MemAvailable: 8192 kB\n",
		"/proc/self/cgroup": "4:cpu,cpuacct:/controller\n5:memory:/controller\n",
		"/sys/fs/cgroup/cpu,cpuacct/controller/cpu.cfs_quota_us":  "25000",
		"/sys/fs/cgroup/cpu,cpuacct/controller/cpu.cfs_period_us": "100000",
		"/sys/fs/cgroup/memory/controller/memory.limit_in_bytes":  "4194304",
		"/sys/fs/cgroup/memory/controller/memory.usage_in_bytes":  "3145728",
	}
	r := readResources(func(p string) ([]byte, error) {
		v, ok := files[filepath.ToSlash(p)]
		if !ok {
			return nil, os.ErrNotExist
		}
		return []byte(v), nil
	})
	if r.CPUShare != .25 || r.MemoryBytes != 1048576 {
		t.Fatal(r)
	}
}
