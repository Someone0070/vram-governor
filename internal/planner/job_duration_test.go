package planner

import (
	"testing"
	"vram-governor/internal/capability"
)

func TestDurationUsesMeanRatesAndRetainsRiskSeparately(t *testing.T) {
	p := Placement{Slots: 4, Rates: map[int]RateDistribution{4: {
		Prompt: capability.Distribution{Mean: 200, Spread: 2000, Count: 2},
		Decode: capability.Distribution{Mean: 32, Spread: 320, Count: 2},
	}}}
	seconds, known := JobDuration(p, 5000, 1600, 4)
	if !known || seconds != 300 {
		t.Fatal(seconds, known)
	}
	if p.Rates[4].Decode.PredictiveVariance() == 0 {
		t.Fatal("prediction risk was discarded")
	}
}

func TestNoEvidenceCannotCreateServiceRate(t *testing.T) {
	p := ResolveEstimates(Placement{ID: "unknown-instance", Model: "m", Cards: []string{"unmeasured"}, Slots: 4}, nil, "disk")
	if !p.SpeedUnknown || p.DecodeTPS != 0 || p.PromptTPS != 0 || p.DecodeEvidence != 0 || p.PromptEvidence != 0 {
		t.Fatal(p)
	}
	if _, known := JobDuration(p, 5000, 1600, 4); known {
		t.Fatal("missing evidence produced a duration")
	}
}

func TestMixedPhasesUsePlacementStreamConcurrency(t *testing.T) {
	p := Placement{ID: "split", Slots: 4, Context: 100000, Rates: map[int]RateDistribution{}}
	for n := 1; n <= 4; n++ {
		p.Rates[n] = RateDistribution{Prompt: capability.Measure([]float64{200}), Decode: capability.Measure([]float64{32})}
	}
	jobs := []Job{{ID: "p1", PromptTokens: 5000}, {ID: "p2", PromptTokens: 5000}, {ID: "d1", OutputTokens: 800}, {ID: "d2", OutputTokens: 800}}
	assignments, finish := Drain(p, jobs, 0, 4)
	if len(assignments) != 4 || finish != 100 {
		t.Fatal(assignments, finish)
	}
	for _, a := range assignments {
		if a.Finish != 100 {
			t.Fatal(a)
		}
	}
}
