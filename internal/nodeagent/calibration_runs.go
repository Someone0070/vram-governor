package nodeagent

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"vram-governor/internal/wsproto"
)

var calibrationRunnerMu sync.Mutex

func calibrationRunnerPath() string {
	if path := strings.TrimSpace(os.Getenv("VRAM_LLAMA_CALRUN")); path != "" {
		return path
	}
	return "/usr/local/sbin/vram-llama-calrun"
}

func calibrationJobFromCommand(command wsproto.CommandPayload) (map[string]any, error) {
	args := command.Args
	job := map[string]any{"run_id": args["run_id"]}
	for _, key := range []string{"accelerator_ids", "models", "prompt_tokens", "output_tokens", "slots", "speckv", "kv_types", "draft", "budget_seconds", "apply"} {
		value, ok := args[key]
		if !ok {
			return nil, fmt.Errorf("%s is required", key)
		}
		job[key] = value
	}
	encoded, err := json.Marshal(job)
	if err != nil {
		return nil, err
	}
	var normalized map[string]any
	if err = json.Unmarshal(encoded, &normalized); err != nil {
		return nil, err
	}
	if err = validateCalibrationJob(normalized); err != nil {
		return nil, err
	}
	return normalized, nil
}

func validateCalibrationJob(job map[string]any) error {
	text, ok := job["run_id"].(string)
	if !ok || strings.TrimSpace(text) == "" || strings.ContainsAny(text, "/\\") || len(text) > 128 {
		return fmt.Errorf("run_id is required")
	}
	for _, key := range []string{"accelerator_ids", "models", "prompt_tokens", "kv_types"} {
		values, ok := job[key].([]any)
		limits := map[string]int{"accelerator_ids": 32, "models": 8, "prompt_tokens": 16, "kv_types": 14}
		if !ok || len(values) == 0 || len(values) > limits[key] {
			return fmt.Errorf("%s must be a nonempty list", key)
		}
		if key == "accelerator_ids" || key == "models" || key == "kv_types" {
			for _, value := range values {
				item, ok := value.(string)
				if !ok || strings.TrimSpace(item) == "" {
					return fmt.Errorf("%s contains an invalid value", key)
				}
			}
		}
	}
	if values, ok := job["slots"].([]any); !ok || len(values) > 32 {
		return fmt.Errorf("slots must be a list with at most 32 values")
	}
	number := func(key string, low, high float64) bool {
		value, ok := job[key].(float64)
		return ok && value >= low && value <= high && value == float64(int64(value))
	}
	if !number("output_tokens", 1, 32768) || !number("budget_seconds", 1, 14400) {
		return fmt.Errorf("output_tokens or budget_seconds is out of range")
	}
	for _, value := range job["prompt_tokens"].([]any) {
		n, ok := value.(float64)
		if !ok || n < 1 || n > 131072 || n != float64(int64(n)) {
			return fmt.Errorf("prompt_tokens contains an invalid value")
		}
	}
	for _, value := range job["slots"].([]any) {
		n, ok := value.(float64)
		if !ok || n < 1 || n > 128 || n != float64(int64(n)) {
			return fmt.Errorf("slots contains an invalid value")
		}
	}
	for _, key := range []string{"speckv", "draft", "apply"} {
		if _, ok := job[key].(bool); !ok {
			return fmt.Errorf("%s must be boolean", key)
		}
	}
	return nil
}

func (p *commandProcessor) startCalibrationRun(command wsproto.CommandPayload) (map[string]any, string) {
	job, err := calibrationJobFromCommand(command)
	if err != nil {
		return nil, err.Error()
	}
	runID := job["run_id"].(string)
	calibrationRunnerMu.Lock()
	defer calibrationRunnerMu.Unlock()
	base := filepath.Dir(p.cfg.CommandStatePath)
	if base == "." || base == "" {
		base = os.TempDir()
	}
	dir := filepath.Join(base, "calibration-runs")
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, "cannot prepare calibration job"
	}
	jobPath := filepath.Join(dir, runID+".job.json")
	body, _ := json.Marshal(job)
	if err = os.WriteFile(jobPath, body, 0600); err != nil {
		return nil, "cannot persist calibration job"
	}
	runner := calibrationRunnerPath()
	cmd := exec.Command("setsid", runner, "start", jobPath)
	if err = cmd.Start(); err != nil {
		_ = os.Remove(jobPath)
		return nil, "cannot start calibration runner: " + err.Error()
	}
	_ = cmd.Process.Release()
	return map[string]any{"run_id": runID, "state": "starting"}, ""
}

func (p *commandProcessor) cancelCalibrationRun(command wsproto.CommandPayload) (map[string]any, string) {
	runID, _ := command.Args["run_id"].(string)
	if strings.TrimSpace(runID) == "" {
		return nil, "run_id is required"
	}
	cmd := exec.Command(calibrationRunnerPath(), "cancel", runID)
	if output, err := cmd.CombinedOutput(); err != nil {
		if len(output) > 0 {
			return nil, strings.TrimSpace(string(output))
		}
		return nil, "calibration cancellation failed"
	}
	return map[string]any{"run_id": runID, "state": "cancelling"}, ""
}
