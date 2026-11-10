package nodeagent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"vram-governor/internal/wsproto"
)

const aiModeCommandTimeout = 60 * time.Second

func readAIModeStatus(commandPath, statePath string, now time.Time) *wsproto.AIModeStatus {
	if commandPath == "" {
		return nil
	}
	if _, err := os.Stat(commandPath); err != nil {
		return nil
	}
	status := &wsproto.AIModeStatus{Supported: true}
	raw, err := os.ReadFile(statePath)
	if err != nil || len(raw) > 64 {
		return status
	}
	expires, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return status
	}
	until := time.Unix(expires, 0).UTC()
	if !until.After(now) {
		return status
	}
	status.Enabled = true
	status.Until = until.Format(time.RFC3339)
	return status
}

func validateAIModeArgs(args map[string]any) (bool, int, error) {
	for key := range args {
		if key != "enabled" && key != "minutes" {
			return false, 0, errors.New("unknown AI mode argument: " + key)
		}
	}
	enabled, ok := args["enabled"].(bool)
	if !ok {
		return false, 0, errors.New("enabled must be a boolean")
	}
	value, hasMinutes := args["minutes"]
	if !hasMinutes {
		if enabled {
			return false, 0, errors.New("minutes is required when AI mode is enabled")
		}
		return false, 0, nil
	}
	minutes, ok := aiModeInteger(value)
	if !ok || minutes < 1 || minutes > 720 {
		return false, 0, errors.New("minutes must be an integer from 1 to 720")
	}
	return enabled, minutes, nil
}

func aiModeInteger(value any) (int, bool) {
	var parsed int64
	switch number := value.(type) {
	case int:
		parsed = int64(number)
	case int64:
		parsed = number
	case json.Number:
		var err error
		parsed, err = number.Int64()
		if err != nil {
			return 0, false
		}
	case float64:
		if math.IsNaN(number) || math.IsInf(number, 0) || number != math.Trunc(number) || number < math.MinInt64 || number > math.MaxInt64 {
			return 0, false
		}
		parsed = int64(number)
	default:
		return 0, false
	}
	if int64(int(parsed)) != parsed {
		return 0, false
	}
	return int(parsed), true
}

func executeAIModeCommand(ctx context.Context, command string, args ...string) (string, error) {
	var process *exec.Cmd
	if runtime.GOOS == "windows" && (strings.EqualFold(filepath.Ext(command), ".cmd") || strings.EqualFold(filepath.Ext(command), ".bat")) {
		interpreter := os.Getenv("ComSpec")
		if interpreter == "" {
			interpreter = "cmd.exe"
		}
		process = exec.CommandContext(ctx, interpreter, append([]string{"/d", "/c", command}, args...)...)
	} else {
		process = exec.CommandContext(ctx, command, args...)
	}
	var stderr bytes.Buffer
	process.Stdin = nil
	process.Stdout = io.Discard
	process.Stderr = &stderr
	err := process.Run()
	return strings.TrimSpace(stderr.String()), err
}

func (p *commandProcessor) setAIMode(ctx context.Context, args map[string]any, markSideEffect func()) (map[string]any, string) {
	enabled, minutes, err := validateAIModeArgs(args)
	if err != nil {
		return nil, err.Error()
	}
	if _, err := os.Stat(p.cfg.AIModeCommand); err != nil {
		if os.IsNotExist(err) {
			return nil, "AI mode is not installed on this node"
		}
		return nil, "AI mode command is unavailable"
	}
	commandArgs := []string{"off"}
	if enabled {
		commandArgs = []string{"on", strconv.Itoa(minutes)}
	}
	timeout := p.aiModeTimeout
	if timeout <= 0 {
		timeout = aiModeCommandTimeout
	}
	commandCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if markSideEffect != nil {
		markSideEffect()
	}
	runner := p.runAIModeCommand
	if runner == nil {
		runner = executeAIModeCommand
	}
	stderr, err := runner(commandCtx, p.cfg.AIModeCommand, commandArgs...)
	if err != nil {
		if commandCtx.Err() != nil {
			return nil, "AI mode command timed out"
		}
		if stderr != "" {
			return nil, stderr
		}
		return nil, "AI mode command failed"
	}
	status := readAIModeStatus(p.cfg.AIModeCommand, p.cfg.AIModeStatePath, time.Now())
	if status == nil {
		return map[string]any{"enabled": false, "until": ""}, ""
	}
	return map[string]any{"enabled": status.Enabled, "until": status.Until}, ""
}
