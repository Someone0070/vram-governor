package sim

import (
	"testing"
	"time"
	"vram-governor/internal/planner"
	"vram-governor/internal/trace"
)

func fleet27() planner.Snapshot {
	two := planner.Placement{ID: "two", NodeID: "n", Model: "27B", Cards: []string{"a", "b"}, Slots: 7, Context: 57000, DecodeTPS: 31, PromptTPS: 1000, Efficiency: .25, LoadSeconds: 8, UnloadSeconds: 1}
	three := two
	three.ID = "three"
	three.Cards = []string{"a", "b", "c"}
	three.Slots = 16
	three.Context = 60000
	three.DecodeTPS = 40.9
	for n := 1; n <= 16; n++ {
		three.Curve = append(three.Curve, planner.Speed{Concurrency: n, DecodeTPS: 40.9 + 6.5*float64(n-1)})
		if n <= 7 {
			two.Curve = append(two.Curve, planner.Speed{Concurrency: n, DecodeTPS: 31 + 3*float64(n-1)})
		}
	}
	small := planner.Placement{ID: "small", NodeID: "n", Model: "small", Cards: []string{"d"}, Slots: 2, Context: 10000, DecodeTPS: 20, PromptTPS: 1000, LoadSeconds: 2}
	return planner.Snapshot{Nodes: []planner.Node{{ID: "n", Cards: []planner.Card{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}}}}, Placements: []planner.Placement{two}, Candidates: []planner.Placement{two, three, small}}
}
func TestPlannerBeatsTodayMixedTrace(t *testing.T) {
	arrivals := []trace.Arrival{}
	for i := 0; i < 7; i++ {
		arrivals = append(arrivals, trace.Arrival{Model: "27B", MaxOutput: 1000})
	}
	arrivals = append(arrivals, trace.Arrival{Model: "small", MaxOutput: 100}, trace.Arrival{Model: "small", Offset: 10 * time.Second, MaxOutput: 100})
	today, err := Replay(fleet27(), arrivals, "today")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Replay(fleet27(), arrivals, "planner")
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Unplaced) > 0 || plan.Makespan >= today.Makespan {
		t.Fatalf("planner=%+v today=%+v", plan, today)
	}
	if plan.CardBusyShare["c"] <= 0 || today.CardBusyShare["c"] != 0 || plan.Switches < 1 {
		t.Fatalf("move not replayed: %+v vs %+v", plan, today)
	}
	if plan.MeanQueueWait < 0 || plan.P90QueueWait < 0 || len(plan.BusyPeriods) != 1 {
		t.Fatalf("metrics: %+v", plan)
	}
}
func TestReplayBusyPeriodsAndUnplaceable(t *testing.T) {
	arrivals := []trace.Arrival{{Model: "small", MaxOutput: 10}, {Model: "small", Offset: 100 * time.Second, MaxOutput: 10}, {Model: "missing", Offset: 200 * time.Second, MaxOutput: 10}}
	p, err := Replay(fleet27(), arrivals, "planner")
	if err != nil {
		t.Fatal(err)
	}
	if len(p.BusyPeriods) != 3 || len(p.Unplaced) != 1 {
		t.Fatalf("periods/unplaced: %+v", p)
	}
	if _, err := Replay(fleet27(), arrivals, "unknown"); err == nil {
		t.Fatal("accepted invalid policy")
	}
}

func TestReplayArrivalDuringLoadPreservesPaidSwitch(t *testing.T) {
	p := planner.Placement{ID: "p", NodeID: "n", Model: "m", Cards: []string{"a"}, Slots: 2, Context: 1000, DecodeTPS: 10, LoadSeconds: 10, Curve: []planner.Speed{{Concurrency: 1, DecodeTPS: 10}, {Concurrency: 2, DecodeTPS: 20}}}
	fleet := planner.Snapshot{Nodes: []planner.Node{{ID: "n", Cards: []planner.Card{{ID: "a"}}}}, Candidates: []planner.Placement{p}}
	arrivals := []trace.Arrival{{Model: "m", MaxOutput: 100}, {Model: "m", Offset: 5 * time.Second, MaxOutput: 100}}
	got, err := Replay(fleet, arrivals, "planner")
	if err != nil {
		t.Fatal(err)
	}
	if got.Makespan != 20 || got.Switches != 1 || len(got.Unplaced) != 0 {
		t.Fatalf("load was paid twice: %+v", got)
	}
	if got.MeanQueueWait != 7.5 || got.P90QueueWait != 10 || got.CardBusyShare["a"] != 1 {
		t.Fatalf("wrong event metrics: %+v", got)
	}
}
