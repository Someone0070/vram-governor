package sim

import (
	"encoding/json"
	"math"
	"reflect"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
	"vram-governor/internal/trace"
)

var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func at(seconds float64) *time.Time { v := epoch.Add(time.Duration(seconds * 1e9)); return &v }
func record(id, model, target string, cards []string, arrival, start, finish float64, prompt, output int64, pr, dr float64) trace.Record {
	return trace.Record{ID: id, Model: model, TargetID: target, AcceleratorIDs: cards, Arrival: *at(arrival), AdmittedAt: at(start), StartedAt: at(start), FinishedAt: at(finish), Status: "succeeded", WorkloadType: "llm.chat", PromptTokens: prompt, CompletionTokens: output, PromptTPS: pr, DecodeTPS: dr}
}
func candidate(e Evidence, model string, cards []string) planner.Placement {
	for _, p := range e.Fleet.Candidates {
		if p.Model == model && cardKey(p.Cards) == cardKey(cards) && e.Targets[p.ID] != "" {
			return p
		}
	}
	return planner.Placement{}
}
func TestTraceEvidenceMediansOverlapAndAllCards(t *testing.T) {
	cards := []string{"n-gpu0", "n-gpu1", "n-gpu2"}
	rows := []trace.Record{
		record("a", "m", "target", cards, 0, 1, 11, 100, 100, 10, 10),
		record("b", "m", "target", cards, 1, 2, 12, 100, 100, 30, 30),
		record("c", "m", "target", cards, 12, 13, 23, 100, 100, 1000, 1000),
	}
	e := BuildEvidence(rows, nil)
	p := candidate(e, "m", cards)
	if len(e.Fleet.Nodes) != 1 || len(e.Fleet.Nodes[0].Cards) != 3 || p.Slots != 2 {
		t.Fatalf("missing fleet or overlap: %+v", e.Fleet)
	}
	if p.DecodeTPS != 30 || p.PromptTPS != 30 || p.DecodeEvidence != 1 || p.CurveEvidence != 1 {
		t.Fatalf("not measured medians: %+v", p)
	}
	if planner.Rate(p, 2, false) != 40 || planner.Rate(p, 1, false) != 1000 {
		t.Fatalf("wrong per-concurrency medians: %+v", p.Curve)
	}
	reverse := []trace.Record{rows[2], rows[1], rows[0]}
	if !reflect.DeepEqual(e, BuildEvidence(reverse, nil)) {
		t.Fatal("evidence depends on input order")
	}
}
func TestTraceLoadPrecedenceExcludesIdleAndUsesCapabilityFallback(t *testing.T) {
	cards := []string{"n-gpu0"}
	rows := []trace.Record{
		record("a", "a", "target", cards, 0, 0, 10, 0, 100, 0, 10),
		record("b", "b", "target", cards, 100, 104, 114, 0, 100, 0, 10),
		record("c", "b", "target", cards, 200, 201, 211, 0, 100, 0, 10),
	}
	rows[1].AdmittedAt = at(103)
	views := []planner.CapabilityView{
		{Model: "b", Cards: cards, Identity: capability.Identity{GGUF: capability.File{Size: 2e9}}, LoadTime: map[string]float64{"disk": 99}},
		{Model: "c", Cards: cards, Identity: capability.Identity{GGUF: capability.File{Size: 4e9}}},
	}
	e := BuildEvidence(rows, views)
	p := candidate(e, "b", cards)
	if p.LoadSeconds != 3 || p.LoadEvidence != "trace:switch-gap" {
		t.Fatalf("idle or same-model gap counted: %+v", p)
	}
	// With no target transition, capability is used; with no exact load the
	// existing size-scaled estimator supplies the next model.
	e = BuildEvidence(rows[1:], views)
	p = candidate(e, "b", cards)
	if p.LoadSeconds != 99 || p.LoadEvidence != "capability:disk" {
		t.Fatalf("capability load lost: %+v", p)
	}
	p = planner.Placement{Model: "c", Cards: cards}
	seconds, why := planner.LoadEstimate(p.Model, p.Cards, views, "disk")
	if seconds != 198 || why != "tier-median-per-GB:disk" {
		t.Fatalf("size fallback: %v %s", seconds, why)
	}
}
func TestCapabilityAddsPhysicalCardsAndExactConfiguration(t *testing.T) {
	r := record("a", "m", "target", []string{"n-gpu0"}, 0, 0, 10, 0, 100, 0, 10)
	view := planner.CapabilityView{Model: "m", Cards: []string{"n-gpu1", "n-gpu2"}, Config: capability.Config{Context: 4096, Slots: 4}, SpeedCurve: []capability.SpeedPoint{{Concurrency: 1, DecodeTPS: 20, PromptTPS: 100}}, LoadTime: map[string]float64{"disk": 2}}
	e := BuildEvidence([]trace.Record{r}, []planner.CapabilityView{view})
	if len(e.Fleet.Nodes[0].Cards) != 3 {
		t.Fatal(e.Fleet.Nodes)
	}
	found := false
	for _, p := range e.Fleet.Candidates {
		if cardKey(p.Cards) == "n-gpu1,n-gpu2" && p.Slots == 4 && p.DecodeTPS == 20 {
			found = true
		}
	}
	if !found {
		t.Fatal("missing exact capability configuration with unknown regression")
	}
}
func TestRuntimeAliasesRequireUnambiguousPhysicalMapping(t *testing.T) {
	rows := []trace.Record{record("a", "m", "target", []string{"n-gpu0", "n-gpu1", "n-gpu2"}, 0, 0, 10, 0, 100, 0, 10)}
	v := planner.CapabilityView{Model: "m", Cards: []string{"CUDA0", "CUDA1"}, SpeedCurve: []capability.SpeedPoint{{TargetID: "calibration:gpus0-2"}}}
	got := normalizedViews(rows, []planner.CapabilityView{v})
	if !reflect.DeepEqual(got[0].Cards, []string{"n-gpu0", "n-gpu2"}) || v.Cards[0] != "CUDA0" {
		t.Fatalf("mapping or mutation: %+v", got)
	}
	rows = append(rows, record("b", "m", "other", []string{"other-gpu0", "other-gpu2"}, 0, 0, 10, 0, 100, 0, 10))
	got = normalizedViews(rows, []planner.CapabilityView{v})
	if got[0].Cards[0] != "CUDA0" {
		t.Fatal("ambiguous node inferred")
	}
}
func TestReplayRecordsPredictsInsteadOfCopyingActualTimes(t *testing.T) {
	rows := []trace.Record{record("a", "m", "t", []string{"n-gpu0"}, 0, 5, 15, 0, 100, 0, 10), record("b", "m", "t", []string{"n-gpu0"}, 30, 50, 60, 0, 100, 0, 10)}
	e := BuildEvidence(rows, nil)
	got, err := ReplayRecords(e, rows, "today")
	if err != nil {
		t.Fatal(err)
	}
	if got.MedianService != 10 || got.MeanQueueWait != 0 || len(got.BusyPeriods) != 2 {
		t.Fatalf("copied actual start or wrong service: %+v", got)
	}
	v := Validate(rows, got)
	if v.ActualWait.Median != 12.5 || v.SimulatedWait.Median != 0 || v.ActualService.Median != 10 || len(v.PerJob) != 2 {
		t.Fatalf("wrong paired metrics: %+v", v)
	}
	// Durations are calibrated once. Changing a replay job's actual timestamps
	// cannot change scheduling or simulated service.
	changed := append([]trace.Record(nil), rows...)
	changed[0].StartedAt = at(100)
	changed[0].FinishedAt = at(1000)
	again, err := ReplayRecords(e, changed, "today")
	if err != nil || !reflect.DeepEqual(got, again) {
		t.Fatal("actual timestamps leaked into prediction")
	}
}
func TestOpaqueServiceUsesOutcomeMedianAndKeepsZeroOutput(t *testing.T) {
	rows := []trace.Record{record("a", "speech", "t", []string{"n-gpu0"}, 0, 0, 2, 0, 0, 0, 0), record("b", "speech", "t", []string{"n-gpu0"}, 10, 10, 16, 0, 0, 0, 0)}
	e := BuildEvidence(rows, nil)
	got, err := ReplayRecords(e, rows, "today")
	if err != nil {
		t.Fatal(err)
	}
	if got.MedianService != 4 || len(got.Unplaced) > 0 {
		t.Fatalf("missing opaque service: %+v", got)
	}
	r := rows[0]
	r.ID = "unknown-outcome"
	r.StartedAt = nil
	r.Status = "failed"
	if d := e.duration(r, &e.Fleet.Candidates[0], 1); d != 4 {
		t.Fatalf("missing aggregate fallback: %v", d)
	}
}
func TestReplayUnplacedReasonsAllUnplacedErrorAndRejected(t *testing.T) {
	rows := []trace.Record{{ID: "missing", Model: "absent", Arrival: epoch}}
	got, err := ReplayRecords(BuildEvidence(nil, nil), rows, "today")
	if err == nil || got.UnplacedCount != 1 || len(got.UnplacedExamples) != 1 || got.UnplacedExamples[0].Reason == "" {
		t.Fatalf("silent all-unplaced run: %+v %v", got, err)
	}
	rows[0].Status = "rejected"
	got, err = ReplayRecords(BuildEvidence(nil, nil), rows, "today")
	if len(got.Unplaced) != 0 || len(got.TraceRejected) != 1 {
		t.Fatalf("rejected admission was scheduled: %+v %v", got, err)
	}
	if _, err = ReplayRecords(Evidence{}, nil, "typo"); err == nil {
		t.Fatal("unknown policy accepted")
	}
}
func TestPlannerCanUseAdditionalCardDeterministically(t *testing.T) {
	rows := []trace.Record{record("a", "m", "t", []string{"n-gpu0"}, 0, 0, 10, 0, 100, 0, 10), record("b", "m", "t", []string{"n-gpu0"}, 0, 10, 20, 0, 100, 0, 10)}
	view := planner.CapabilityView{Model: "m", Cards: []string{"n-gpu1"}, Config: capability.Config{Context: 1000, Slots: 1}, SpeedCurve: []capability.SpeedPoint{{Concurrency: 1, DecodeTPS: 100, PromptTPS: 100}}, LoadTime: map[string]float64{"disk": 1}}
	e := BuildEvidence(rows, []planner.CapabilityView{view})
	today, err := ReplayRecords(e, rows, "today")
	if err != nil {
		t.Fatal(err)
	}
	planned, err := ReplayRecords(e, rows, "planner")
	if err != nil {
		t.Fatal(err)
	}
	if planned.Makespan >= today.Makespan || planned.CardBusyShare["n-gpu1"] <= 0 || planned.Switches == 0 {
		t.Fatalf("planner=%+v today=%+v", planned, today)
	}
	a, _ := json.Marshal(planned)
	for n := 0; n < 5; n++ {
		again, err := ReplayRecords(e, rows, "planner")
		b, _ := json.Marshal(again)
		if err != nil || string(a) != string(b) {
			t.Fatal("nondeterministic replay")
		}
	}
}
func TestBusyUnionNeverDoubleCountsSharedJobs(t *testing.T) {
	rows := []trace.Record{record("a", "m", "t", []string{"n-gpu0"}, 0, 2, 8, 0, 60, 0, 10), record("b", "m", "t", []string{"n-gpu0"}, 0, 4, 10, 0, 60, 0, 10)}
	simulated := Metrics{Makespan: 10, CardBusyShare: map[string]float64{"n-gpu0": 0}, Jobs: []JobResult{{ID: "a", Start: 1, Finish: 7, Cards: []string{"n-gpu0"}}, {ID: "b", Start: 3, Finish: 9, Cards: []string{"n-gpu0"}}}}
	v := Validate(rows, simulated)
	if math.Abs(v.ActualCardBusyShare["n-gpu0"]-.8) > 1e-9 || math.Abs(v.SimulatedCardBusyShare["n-gpu0"]-.8) > 1e-9 {
		t.Fatalf("double counted busy: %+v", v)
	}
}

func TestReplayConcurrentCurveRescalesExistingWork(t *testing.T) {
	rows := []trace.Record{record("a", "m", "t", []string{"n-gpu0"}, 0, 0, 10, 0, 100, 0, 10), record("b", "m", "t", []string{"n-gpu0"}, 20, 20, 40, 0, 100, 0, 5), record("c", "m", "t", []string{"n-gpu0"}, 20, 20, 40, 0, 100, 0, 5)}
	e := BuildEvidence(rows, nil)
	replay := []trace.Record{rows[0], rows[1]}
	replay[1].Arrival = epoch
	got, err := ReplayRecords(e, replay, "today")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Jobs) != 2 || got.Jobs[0].Service != 20 || got.Jobs[1].Service != 20 {
		t.Fatalf("existing work did not adopt concurrent measured rate: %+v", got)
	}
}
func TestReplayJoinsLoadingPlacementWithoutPayingAgain(t *testing.T) {
	rows := []trace.Record{record("a", "a", "t", []string{"n-gpu0"}, 0, 0, 1, 0, 10, 0, 10), record("b", "b", "t", []string{"n-gpu0"}, 5, 15, 25, 0, 100, 0, 10), record("c", "b", "t", []string{"n-gpu0"}, 6, 15, 25, 0, 100, 0, 10)}
	e := BuildEvidence(rows, nil)
	got, err := ReplayRecords(e, rows, "today")
	if err != nil {
		t.Fatal(err)
	}
	if got.Switches != 1 || len(got.Jobs) != 3 || got.Jobs[1].Start != 15 || got.Jobs[2].Start != 15 || got.Makespan != 25 {
		t.Fatalf("load paid twice or admission waited until first completion: %+v", got)
	}
}
func TestReplayRespectsSharedContextPool(t *testing.T) {
	rows := []trace.Record{record("a", "m", "t", []string{"n-gpu0"}, 0, 0, 10, 0, 100, 0, 10), record("b", "m", "t", []string{"n-gpu0"}, 0, 0, 10, 0, 100, 0, 10)}
	e := BuildEvidence(rows, nil)
	e.Fleet.Candidates[0].Context = 100
	got, err := ReplayRecords(e, rows, "today")
	if err != nil {
		t.Fatal(err)
	}
	if got.Makespan != 20 || got.MeanQueueWait != 5 {
		t.Fatalf("shared context overcommitted: %+v", got)
	}
}
func TestValidationOverrunCannotDiluteActualBusyShare(t *testing.T) {
	rows := []trace.Record{record("a", "m", "t", []string{"n-gpu0"}, 0, 0, 10, 0, 100, 0, 10)}
	v := Validate(rows, Metrics{Makespan: 1000, CardBusyShare: map[string]float64{"n-gpu0": 0}, Jobs: []JobResult{{ID: "a", Start: 0, Finish: 1000, Cards: []string{"n-gpu0"}}}})
	if v.ActualCardBusyShare["n-gpu0"] != 1 || v.SimulatedCardBusyShare["n-gpu0"] != 1 || v.ObservationSeconds != 10 {
		t.Fatalf("overrun changed actual observation window: %+v", v)
	}
	missing := Validate(rows, Metrics{})
	if len(missing.MissingSimulated) != 1 {
		t.Fatal("missing served job was silently excluded")
	}
}

func TestBusyPeriodsMergeTouchingWorkAndIgnoreUnplacedIdleGaps(t *testing.T) {
	rows := []trace.Record{record("a", "m", "t", []string{"n-gpu0"}, 0, 0, 10, 0, 100, 0, 10), record("b", "m", "t", []string{"n-gpu0"}, 10, 10, 20, 0, 100, 0, 10), {ID: "missing", Model: "unknown", Arrival: *at(100)}}
	got, err := ReplayRecords(BuildEvidence(rows, nil), rows, "today")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.BusyPeriods) != 1 || got.BusyPeriods[0].Makespan != 20 {
		t.Fatalf("idle time counted as busy: %+v", got.BusyPeriods)
	}
}
func TestCandidateSlotGenerationUsesParallelismInsteadOfHistory(t *testing.T) {
	rows := []trace.Record{}
	for i := 0; i < 40; i++ {
		start := float64(i * 20)
		rows = append(rows, record(string(rune('a'+i)), "m", "t", []string{"n-gpu0"}, start, start, start+10, 0, 100, 0, 10))
	}
	view := planner.CapabilityView{Model: "m", Cards: []string{"n-gpu0"}, Config: capability.Config{Context: 1000, Slots: 2}, Fit: capability.Model{Devices: map[string]capability.Coefficients{"n-gpu0": {Fixed: 100, Count: 1}}}, LoadTime: map[string]float64{"disk": 1}, SpeedCurve: []capability.SpeedPoint{{Concurrency: 1, DecodeTPS: 10, PromptTPS: 100}}}
	e := BuildEvidence(rows, []planner.CapabilityView{view})
	if len(e.Fleet.Candidates) > 8 {
		t.Fatalf("redundant configurations scale with arrivals: %d", len(e.Fleet.Candidates))
	}
	for _, p := range e.Fleet.Candidates {
		if p.Slots > 2 {
			t.Fatalf("historical arrival count became slot demand: %+v", p)
		}
	}
}
