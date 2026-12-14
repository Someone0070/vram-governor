package nodeagent

import (
	"math"
	"testing"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
)

func TestModelDiskThroughputPoolsMeasuredSamples(t *testing.T) {
	d := &modelDisk{}
	for _, rate := range []float64{100, 200, 300} {
		d.observeThroughputLocked(rate)
	}
	if d.throughputStats.Count != 3 || d.throughput != 200 || math.Abs(d.throughputStats.Spread-100) > 0 {
		t.Fatal(d.throughputStats)
	}
	a := planner.DiskFetch{Model: "m", Seconds: 1, Duration: capability.Distribution{Mean: 1, Count: 2}}
	b := a
	b.Seconds = 5
	b.Duration = capability.Distribution{Mean: 5, Spread: 3, Count: 6}
	if !sameDiskFetch(a, b) {
		t.Fatal("new measurement changed copy identity")
	}
	b.SourcePath = "changed"
	if sameDiskFetch(a, b) {
		t.Fatal("source change ignored")
	}
}
