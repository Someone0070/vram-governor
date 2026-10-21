package planner

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func TestMarginalCurves(t *testing.T) {
	for _, test := range []struct {
		name      string
		c, recent ImprovementCurve
		seconds   float64
		bytes     uint64
		want      bool
	}{
		{"unmeasured", ImprovementCurve{}, ImprovementCurve{}, 1, 1, true},
		{"flat", ImprovementCurve{Evaluations: 1, Seconds: .1, Bytes: 100}, ImprovementCurve{}, .1, 100, false},
		{"valuable", ImprovementCurve{Evaluations: 10, Outcomes: 10, ObjectiveM2: 900, Seconds: 1, Bytes: 1000}, ImprovementCurve{}, .1, 100, true},
		{"plateau", ImprovementCurve{Evaluations: 100, Outcomes: 100, ObjectiveM2: .01, Seconds: 10, Bytes: 10000}, ImprovementCurve{}, .1, 100, false},
		{"time costs more than gain", ImprovementCurve{Evaluations: 2, Outcomes: 2, ObjectiveM2: .01, Seconds: 1, Bytes: 100}, ImprovementCurve{}, .5, 50, false},
		{"large next allocation", ImprovementCurve{Evaluations: 10, Gain: 100, Seconds: 1, Bytes: 1000}, ImprovementCurve{}, .1, 100000, false},
		{"recent valuable evidence", ImprovementCurve{Evaluations: 1, Outcomes: 1, Seconds: .1}, ImprovementCurve{Evaluations: 10, Outcomes: 10, ObjectiveM2: 1}, .1, 1, true},
		{"current evidence overrides old", ImprovementCurve{Evaluations: 100, Outcomes: 100, Seconds: 10}, ImprovementCurve{Evaluations: 10, Gain: 100}, .1, 1, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.c.worthwhile(test.recent, test.seconds, test.bytes); got != test.want {
				t.Fatalf("worthwhile=%v want %v", got, test.want)
			}
		})
	}
}

func TestMarginalReturnedPlansDoNotRetainPass(t *testing.T) {
	s := sixCards(70)
	s.Placements = append(s.Placements, s.Candidates[0])
	b := NewPassBudget(context.Background(), time.Hour, Resources{MemoryBytes: 1 << 30, CPUShare: float64(runtime.GOMAXPROCS(0))})
	keep := KeepWithin(s, b)
	plan := SearchWithin(s, b, keep)
	for _, p := range []Plan{keep, plan} {
		for _, h := range p.Holds {
			if h.Placement.budget != nil {
				t.Fatal("returned plan retains pass context")
			}
		}
	}
	for _, p := range append(s.Placements, s.Candidates...) {
		if p.budget != nil {
			t.Fatal("caller snapshot mutated")
		}
	}
}
