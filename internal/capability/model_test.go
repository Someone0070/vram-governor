package capability

import (
	"math"
	"testing"
)

func fixture(context, slots int, flags map[string]string, fixed, token, slot float64) LoadObservation {
	return LoadObservation{Model: "m", Identity: Identity{GGUF: File{Path: "/models/m.gguf", Size: 123, MTimeNS: 456}}, Cards: []string{"gpu0"}, Config: Config{Context: context, Slots: slots, Flags: flags}, Buffers: map[string]Buffers{"gpu0": {Model: fixed - 100, Compute: 75, Output: 25, KV: token * float64(context), RS: slot * float64(slots)}}, FreeMiB: map[string]float64{"gpu0": 20000}, Outcome: "loaded"}
}
func TestFitArchitectures(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		flags                 map[string]string
		fixed, token, rs, swa float64
	}{
		{"dense", map[string]string{"mtp": "false"}, 8000, .125, 0, 0},
		{"mtp", map[string]string{"mtp": "true", "cache-type-k": "q8_0"}, 10000, .2, 60, 0},
		{"hybrid", map[string]string{"mtp": "false"}, 6500, .025, 150, 0},
		{"swa", map[string]string{"swa-full": "false"}, 7000, .035, 0, 96},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rows []LoadObservation
			for _, p := range [][2]int{{2048, 1}, {4096, 1}, {4096, 4}, {8192, 2}, {16384, 8}} {
				o := fixture(p[0], p[1], tc.flags, tc.fixed, tc.token, tc.rs)
				b := o.Buffers["gpu0"]
				b.SWAKV = tc.swa * float64(p[1])
				o.Buffers["gpu0"] = b
				rows = append(rows, o)
			}
			for _, n := range []int{1, 2, 5} {
				m := Fit(rows[:n], rows[0].Identity, rows[0].Cards, rows[0].Config)
				c := m.Devices["gpu0"]
				for i, pair := range [][2]float64{{c.Fixed, tc.fixed}, {c.PerToken, tc.token}, {c.PerSlot, tc.rs + tc.swa}} {
					if math.Abs(pair[0]-pair[1]) > 1e-6 {
						t.Fatalf("%d observations coefficient %d: got %g want %g", n, i, pair[0], pair[1])
					}
				}
				q := rows[0].Config
				q.Context = 12288
				q.Slots = 3
				p := m.Fits(q, rows[0].FreeMiB, 256)
				want := tc.fixed + tc.token*12288 + (tc.rs+tc.swa)*3
				if math.Abs(p.Devices["gpu0"].MiB-want)/want > .03 || !p.Fits || !p.Known {
					t.Fatalf("unseen: %+v want %g", p, want)
				}
			}
		})
	}
}
func TestUnknownCollinearAndPartition(t *testing.T) {
	o := fixture(1024, 1, nil, 1000, .1, 10)
	if Fit(nil, o.Identity, o.Cards, o.Config).Fits(o.Config, o.FreeMiB, 0).Known {
		t.Fatal("zero samples known")
	}
	rows := []LoadObservation{o, fixture(2048, 2, nil, 1000, .1, 10), fixture(4096, 4, nil, 1000, .1, 10)}
	m := Fit(rows, o.Identity, o.Cards, o.Config)
	if m.Devices["gpu0"].Method != "structural" {
		t.Fatal("collinear fit must be structural")
	}
	changed := o.Config
	changed.Flags = map[string]string{"mtp": "true"}
	if Fit(rows, o.Identity, o.Cards, changed).Devices["gpu0"].Count != 0 {
		t.Fatal("flags mixed")
	}
	id := o.Identity
	id.GGUF.MTimeNS++
	if Fit(rows, id, o.Cards, o.Config).Devices["gpu0"].Count != 0 {
		t.Fatal("file changed")
	}
}
func TestOOMLimitsAndMaxima(t *testing.T) {
	o := fixture(1024, 1, nil, 1000, 1, 100)
	m := Fit([]LoadObservation{o}, o.Identity, o.Cards, o.Config)
	if got := m.MaxContext(2, o.Config, map[string]float64{"gpu0": 5000}, 100); got != 3700 {
		t.Fatalf("max context %d", got)
	}
	if got := m.MaxSlots(1000, o.Config, map[string]float64{"gpu0": 5000}, 100); got != 29 {
		t.Fatalf("max slots %d", got)
	}
	fail := o
	fail.Config.Context = 2048
	fail.Outcome = "failed"
	fail.OOM = true
	fail.FreeMiB = map[string]float64{"gpu0": 10000}
	m = Fit([]LoadObservation{o, fail}, o.Identity, o.Cards, o.Config)
	if m.Fits(fail.Config, fail.FreeMiB, 0).Fits {
		t.Fatal("OOM must override nominal fit")
	}
	if !m.Fits(fail.Config, map[string]float64{"gpu0": 11000}, 0).Fits {
		t.Fatal("more free memory should not inherit hard limit")
	}
	if m.Fits(o.Config, map[string]float64{}, 0).Known {
		t.Fatal("unknown free")
	}
}
func TestPriorOnlyScoringAndRolling(t *testing.T) {
	o := fixture(2048, 1, nil, 1000, .1, 10)
	first := ScoreLoad(nil, o)
	if first.Scored || first.Prediction.Known {
		t.Fatal("first scored itself")
	}
	next := o
	b := next.Buffers["gpu0"]
	b.Model += 100
	next.Buffers = map[string]Buffers{"gpu0": b}
	score := ScoreLoad([]LoadObservation{o}, next)
	if !score.Scored || !score.Correct || math.Abs(score.Devices["gpu0"].AbsoluteMiB-100) > 1e-6 {
		t.Fatalf("score %+v", score)
	}
	scores := make([]Score, 51)
	for i := range scores {
		scores[i] = score
	}
	scores[0].Correct = false
	r := Rolling(scores)
	if r.Count != 50 || r.CorrectShare != 1 || math.Abs(r.P90AbsoluteMiB-100) > 1e-6 {
		t.Fatalf("rolling %+v", r)
	}
}
func TestLoadTimesAndSpeedCurve(t *testing.T) {
	rows := []LoadObservation{{Outcome: "loaded", Tier: "ram", WallSeconds: 1}, {Outcome: "loaded", Tier: "ram", WallSeconds: 3}, {Outcome: "loaded", Tier: "disk", WallSeconds: 10}, {Outcome: "failed", Tier: "disk", WallSeconds: 100}}
	times := LoadTimes(rows)
	if times["ram"] != 2 || times["disk"] != 10 {
		t.Fatal(times)
	}
	curve := SpeedCurve([]SpeedObservation{{Model: "m", TargetID: "t", Concurrency: 2, PromptTPS: 100, DecodeTPS: 10}, {Model: "m", TargetID: "t", Concurrency: 2, PromptTPS: 200, DecodeTPS: 20}, {Model: "m", TargetID: "t", Concurrency: 2, Curve: true, DecodeTPS: 1000}})
	if len(curve) != 1 || curve[0].PromptTPS != 150 || curve[0].DecodeTPS != 15 {
		t.Fatal(curve)
	}
}

func TestMultiDeviceResidualAndPartialData(t *testing.T) {
	var rows []LoadObservation
	for i, p := range [][2]int{{1024, 1}, {2048, 1}, {2048, 4}, {4096, 2}, {8192, 3}} {
		o := fixture(p[0], p[1], nil, 1000, .2, 10)
		o.Cards = []string{"gpu1", "gpu0"}
		o.Buffers["gpu1"] = Buffers{Model: 2000, KV: .4 * float64(p[0]), SWAKV: 20 * float64(p[1])}
		if i == 4 {
			b := o.Buffers["gpu0"]
			b.Compute += 20
			o.Buffers["gpu0"] = b
		}
		rows = append(rows, o)
	}
	o := rows[0]
	m := Fit(rows, o.Identity, []string{"gpu0", "gpu1"}, o.Config)
	if m.Devices["gpu0"].ResidualMiB <= 0 || m.Devices["gpu1"].ResidualMiB > 1e-5 {
		t.Fatal(m)
	}
	free := map[string]float64{"gpu0": 10000, "gpu1": 100}
	if m.Fits(o.Config, free, 0).Fits {
		t.Fatal("one device does not fit")
	}
	incomplete := o
	incomplete.MemoryIncomplete = true
	unknown := Fit([]LoadObservation{incomplete}, o.Identity, o.Cards, o.Config)
	if unknown.Devices["gpu0"].Count != 0 {
		t.Fatal("incomplete buffers fitted")
	}
	unknown = Fit(rows, Identity{}, o.Cards, o.Config)
	if unknown.Devices["gpu0"].Count != 0 {
		t.Fatal("unknown identity fitted")
	}
	var bad []LoadObservation
	for _, p := range [][2]int{{1, 1}, {2, 1}, {1, 2}} {
		s := fixture(p[0], p[1], nil, 1000, .2, 10)
		s.Buffers["gpu0"] = Buffers{Model: 1000 - 100*float64(p[0])}
		bad = append(bad, s)
	}
	if Fit(bad, bad[0].Identity, bad[0].Cards, bad[0].Config).Devices["gpu0"].Method != "structural" {
		t.Fatal("negative LS coefficients accepted")
	}
	if Rolling([]Score{{}}).Count != 0 {
		t.Fatal("unknown score counted")
	}
	if CardKey([]string{"b", "a", "a"}) != "a;b" {
		t.Fatal("not a set")
	}
}
func TestFlagStatesAndSpeedOrdering(t *testing.T) {
	for _, tc := range []struct {
		flags map[string]string
		want  string
	}{{nil, "unknown"}, {map[string]string{"mtp": "on"}, "true"}, {map[string]string{"mtp": "off"}, "false"}, {map[string]string{"spec-type": "none"}, "false"}, {map[string]string{"spec-type": "mtp"}, "true"}, {map[string]string{"model-draft": "/draft.gguf"}, "true"}, {map[string]string{"model-draft": ""}, "unknown"}, {map[string]string{"mtp": "auto"}, "auto"}} {
		if got := (Config{Flags: tc.flags}).MTPState(); got != tc.want {
			t.Fatalf("%v got %s", tc.flags, got)
		}
	}
	a := Config{Flags: map[string]string{"mtp": "off", "flash-attn": "on"}}
	b := Config{Flags: map[string]string{"mtp": "false", "flash-attn": "true"}}
	if a.FlagKey() != b.FlagKey() {
		t.Fatal("equivalent flags partitioned")
	}
	if normalizeCapabilityBool("auto") != "auto" {
		t.Fatal("unknown boolean guessed")
	}
	points := SpeedCurve([]SpeedObservation{{Model: "z", TargetID: "a", Concurrency: 1}, {Model: "a", TargetID: "z", Concurrency: 1}, {Model: "a", TargetID: "a", Concurrency: 2}, {Model: "a", TargetID: "a", Concurrency: 1}, {Model: "a", TargetID: "a", Concurrency: 0}})
	if len(points) != 4 || points[0].TargetID != "a" || points[0].Concurrency != 1 || points[3].Model != "z" {
		t.Fatal(points)
	}
}
