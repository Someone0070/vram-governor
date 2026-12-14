package capability

import (
	"encoding/json"
	"testing"
)

func TestCalibrationVariants(t *testing.T) {
	data := []byte(`{"role|gpu0|m|123|456|CUDA0:12288":{"device":"CUDA0","pool":8192,"slots":2,"tg1":40,"tgN":60,"pp":1000,"build":"a"},"slotcost|v2|m|123|456|mtp":{"slot_tokens":128},"m|123|456|CUDA0:12288":{"device":"CUDA0","context":4096,"slots":2,"memory":{"CUDA0":{"model":1000,"KV":400,"RS":20}}},"unknown":{"nope":1},"bad|size|x":4,"sweep|x|2|3|CUDA0:12288":{"skip":true}}`)
	binding := CalibrationBinding{Model: "m", NodeID: "n", TargetID: "n-gpu0", Identity: Identity{GGUF: File{Path: "/models/m.gguf", Size: 123, MTimeNS: 456e9}}, Cards: []string{"n-gpu0"}, Devices: map[string]string{"CUDA0": "n-gpu0"}}
	result, err := ImportCalibration(data, []CalibrationBinding{binding})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Loads) != 3 || result.Skipped != 3 || len(result.Speeds) != 2 {
		t.Fatalf("%+v", result)
	}
	var measured, pooled bool
	for _, o := range result.Loads {
		if o.Source != "calibration" || o.Identity.GGUF.Path != "/models/m.gguf" {
			t.Fatalf("%+v", o)
		}
		if !o.MemoryIncomplete {
			measured = true
			if o.Buffers["n-gpu0"].RS != 20 {
				t.Fatal(o)
			}
		}
		if o.Config.Context == 8192 {
			pooled = true
			if !o.MemoryIncomplete {
				t.Fatal("pool fabricated memory")
			}
		}
	}
	if !measured || !pooled {
		t.Fatal("missing known records")
	}
	if _, err := ImportCalibration([]byte("{"), nil); err == nil {
		t.Fatal("invalid JSON accepted")
	}
}

func TestCalibrationIncompleteAndLegacy(t *testing.T) {
	body := []byte(`{"slotcost|v2|m|123|456":{"slot_tokens":0},"mtp|m|123|456|CUDA0:12288|50,50":{"pool":4096,"slots":2},"bad":{"none":1},"role|short":{},"slotcost|old|m|1|2":{},"role|r|m|nan|2|d":{}}`)
	r, err := ImportCalibration(body, nil)
	if err != nil || len(r.Loads) != 2 || r.Skipped != 4 {
		t.Fatalf("%+v %v", r, err)
	}
	for _, o := range r.Loads {
		if len(o.Incomplete) == 0 || !o.MemoryIncomplete || len(o.Cards) == 0 {
			t.Fatal(o)
		}
	}
	if CalibrationRecordID("source", 3) != "calibration:source:3" {
		t.Fatal("record ID unstable")
	}
}

func TestImportCalibrationCurve(t *testing.T) {
	body, err := json.Marshal(map[string]any{
		"sweep|model|123|456|gpu0:card": map[string]any{
			"pool": 32768, "slots": 2, "tg1": 10, "pp": 100, "tgN": 22,
			"curve": []map[string]any{
				{"concurrency": 1, "tg": 10, "pp": 100},
				{"concurrency": 2, "tg": 22, "pp": 180},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := ImportCalibration(body, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Speeds) != 2 {
		t.Fatalf("got %d speed observations, want 2", len(got.Speeds))
	}
	if got.Speeds[1].Concurrency != 2 || got.Speeds[1].DecodeTPS != 11 || got.Speeds[1].PromptTPS != 90 || !got.Speeds[1].Curve {
		t.Fatalf("unexpected curve observation: %+v", got.Speeds[1])
	}
}
