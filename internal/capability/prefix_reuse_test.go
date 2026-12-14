package capability

import "testing"

func TestPrefixReuseRequiresMeasuredFullSWAFit(t *testing.T) {
	row := fixture(4096, 2, map[string]string{"swa-full": "false"}, 1000, .1, 10)
	c := row.Config
	choice := ChoosePrefixReuse([]LoadObservation{row}, row.Identity, row.Cards, c, row.FreeMiB)
	if choice.Known || choice.SWAFull {
		t.Fatal("sliding-window cost used for full SWA")
	}
	full := fixture(4096, 2, map[string]string{"swa-full": "true"}, 1000, 1, 10)
	choice = ChoosePrefixReuse([]LoadObservation{row, full}, row.Identity, row.Cards, c, row.FreeMiB)
	if !choice.Known || !choice.Fits || !choice.SWAFull {
		t.Fatalf("measured fit not selected: %+v", choice)
	}
	choice = ChoosePrefixReuse([]LoadObservation{full}, row.Identity, row.Cards, c, map[string]float64{"gpu0": 2000})
	if !choice.Known || choice.Fits || choice.SWAFull {
		t.Fatal("non-fitting full SWA selected")
	}
}

func TestFullSWAKVScalesWithContext(t *testing.T) {
	row := fixture(4096, 2, map[string]string{"swa-full": "true"}, 1000, .1, 10)
	buffer := row.Buffers["gpu0"]
	buffer.SWAKV = 4096
	row.Buffers["gpu0"] = buffer
	config := row.Config
	config.Context = 8192
	fit := Fit([]LoadObservation{row}, row.Identity, row.Cards, config)
	prediction := fit.Fits(config, map[string]float64{"gpu0": 8000}, 0)
	if !prediction.Known || prediction.Fits {
		t.Fatalf("full SWA must scale with context: %+v", prediction)
	}
	if fit.Devices["gpu0"].PerToken < 1 {
		t.Fatal("full SWA was treated as fixed per-slot state")
	}
}
