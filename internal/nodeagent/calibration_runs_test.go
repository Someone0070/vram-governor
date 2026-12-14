package nodeagent

import (
	"testing"

	"vram-governor/internal/wsproto"
)

func TestCalibrationRunCommandJobParsing(t *testing.T) {
	command := wsproto.CommandPayload{Command: "calibration.run", Args: map[string]any{
		"run_id": "run-1", "accelerator_ids": []any{"node-gpu0"}, "models": []any{"model-a"},
		"prompt_tokens": []any{float64(128)}, "output_tokens": float64(64), "slots": []any{},
		"speckv": false, "kv_types": []any{"f16"}, "draft": true, "budget_seconds": float64(300), "apply": false,
	}}
	job, err := calibrationJobFromCommand(command)
	if err != nil {
		t.Fatal(err)
	}
	if job["run_id"] != "run-1" || job["apply"] != false {
		t.Fatalf("unexpected parsed job: %+v", job)
	}
	command.Args["run_id"] = "../escape"
	if _, err = calibrationJobFromCommand(command); err == nil {
		t.Fatal("accepted unsafe run identifier")
	}
}

func TestCalibrationCancelCommandIdentity(t *testing.T) {
	processor := &commandProcessor{cfg: &Config{NodeID: "node-a"}}
	_, message := processor.cancelCalibrationRun(wsproto.CommandPayload{Args: map[string]any{"run_id": ""}})
	if message != "run_id is required" {
		t.Fatalf("unexpected validation result %q", message)
	}
}
