package nodeagent

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/wsproto"
)

func writeAIModeTestScript(t *testing.T, statePath, logPath string, hang bool) string {
	t.Helper()
	extension := ".sh"
	var body string
	if runtime.GOOS == "windows" {
		extension = ".cmd"
		if hang {
			body = "@echo off\r\n:loop\r\ngoto loop\r\n"
		} else {
			body = "@echo off\r\n" +
				">>\"" + logPath + "\" echo call-%1 %2\r\n" +
				"if \"%1\"==\"on\" goto on\r\n" +
				"if \"%1\"==\"off\" goto off\r\n" +
				">&2 echo bad action\r\nexit /b 1\r\n" +
				":on\r\n>\"" + statePath + "\" echo 4102444800\r\nexit /b 0\r\n" +
				":off\r\ndel /q \"" + statePath + "\" 2>nul\r\nexit /b 0\r\n"
		}
	} else {
		quote := func(value string) string { return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'" }
		if hang {
			body = "#!/bin/sh\nwhile :; do :; done\n"
		} else {
			body = "#!/bin/sh\nprintf 'call-%s %s\\n' \"$1\" \"$2\" >> " + quote(logPath) + "\n" +
				"case \"$1\" in\n" +
				"  on) printf '4102444800\\n' > " + quote(statePath) + ";;\n" +
				"  off) rm -f " + quote(statePath) + ";;\n" +
				"  *) echo 'bad action' >&2; exit 1;;\n" +
				"esac\n"
		}
	}
	path := filepath.Join(t.TempDir(), "ai-mode"+extension)
	if err := os.WriteFile(path, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func aiModeTestProcessor(t *testing.T, commandPath, statePath string) (*commandProcessor, string) {
	t.Helper()
	secret := strings.Repeat("a", 32)
	cfg := &Config{NodeID: "node-ai", CommandSigningSecret: secret, CommandStatePath: filepath.Join(t.TempDir(), "commands.json"), AIModeCommand: commandPath, AIModeStatePath: statePath}
	return newCommandProcessor(cfg, slog.New(slog.NewTextHandler(io.Discard, nil))), secret
}

func signedAIModeCommand(t *testing.T, secret, id string, issued time.Time, args map[string]any) wsproto.CommandPayload {
	t.Helper()
	command := wsproto.CommandPayload{ID: id, IdempotencyKey: id, NodeID: "node-ai", Command: "set_ai_mode", Args: args, IssuedAt: issued, ExpiresAt: issued.Add(2 * time.Minute)}
	var err error
	command.Signature, err = wsproto.SignCommand(command, []byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func TestSetAIModeCommandOnAndOff(t *testing.T) {
	root := t.TempDir()
	statePath := filepath.Join(root, "state")
	logPath := filepath.Join(root, "calls")
	commandPath := writeAIModeTestScript(t, statePath, logPath, false)
	processor, secret := aiModeTestProcessor(t, commandPath, statePath)
	issued := time.Now().UTC()

	on := processor.Handle(context.Background(), signedAIModeCommand(t, secret, "ai-on", issued, map[string]any{"enabled": true, "minutes": 45}))
	if !on.OK || on.Result["enabled"] != true || on.Result["until"] != "2100-01-01T00:00:00Z" {
		t.Fatalf("AI mode on failed: %+v", on)
	}
	offCommandPath := writeAIModeTestScript(t, statePath, logPath, false)
	offProcessor, offSecret := aiModeTestProcessor(t, offCommandPath, statePath)
	off := offProcessor.Handle(context.Background(), signedAIModeCommand(t, offSecret, "ai-off", time.Now().UTC(), map[string]any{"enabled": false}))
	if !off.OK || off.Result["enabled"] != false || off.Result["until"] != "" {
		t.Fatalf("AI mode off failed: %+v", off)
	}
	if _, err := os.Stat(statePath); !os.IsNotExist(err) {
		t.Fatalf("AI mode state remained after off: %v", err)
	}
	calls, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if fields := strings.Fields(string(calls)); len(fields) != 3 || fields[0] != "call-on" || fields[1] != "45" || fields[2] != "call-off" {
		t.Fatalf("unexpected command arguments: %q", calls)
	}
}

func TestSetAIModeCommandNotInstalled(t *testing.T) {
	root := t.TempDir()
	processor, secret := aiModeTestProcessor(t, filepath.Join(root, "missing-ai-mode"), filepath.Join(root, "state"))
	result := processor.Handle(context.Background(), signedAIModeCommand(t, secret, "not-installed", time.Now().UTC(), map[string]any{"enabled": true, "minutes": 30}))
	if result.OK || result.Error != "AI mode is not installed on this node" || result.Uncertain {
		t.Fatalf("unexpected not-installed result: %+v", result)
	}
}

func TestSetAIModeCommandRejectsBadArgs(t *testing.T) {
	root := t.TempDir()
	commandPath := writeAIModeTestScript(t, filepath.Join(root, "state"), filepath.Join(root, "calls"), false)
	for _, args := range []map[string]any{
		{},
		{"enabled": "yes", "minutes": 30},
		{"enabled": true},
		{"enabled": true, "minutes": 0},
		{"enabled": true, "minutes": 721},
		{"enabled": true, "minutes": 1.5},
		{"enabled": false, "unknown": true},
	} {
		processor, secret := aiModeTestProcessor(t, commandPath, filepath.Join(root, "state"))
		result := processor.Handle(context.Background(), signedAIModeCommand(t, secret, "bad-args", time.Now().UTC(), args))
		if result.OK || result.Error == "" || result.Uncertain {
			t.Fatalf("bad arguments were not rejected safely: args=%v result=%+v", args, result)
		}
	}
}

func TestSetAIModeCommandTimeout(t *testing.T) {
	root := t.TempDir()
	commandPath := writeAIModeTestScript(t, filepath.Join(root, "state"), filepath.Join(root, "calls"), true)
	processor, secret := aiModeTestProcessor(t, commandPath, filepath.Join(root, "state"))
	processor.aiModeTimeout = 50 * time.Millisecond
	result := processor.Handle(context.Background(), signedAIModeCommand(t, secret, "timeout", time.Now().UTC(), map[string]any{"enabled": true, "minutes": 30}))
	if result.OK || result.Error != "AI mode command timed out" || !result.Uncertain || !processor.HasPending() || processor.TargetReady("node-ai") {
		t.Fatalf("unexpected timeout result: %+v pending=%v target_ready=%v", result, processor.HasPending(), processor.TargetReady("node-ai"))
	}
}

func TestReadAIModeStatus(t *testing.T) {
	root := t.TempDir()
	commandPath := filepath.Join(root, "ai-mode")
	statePath := filepath.Join(root, "state")
	if err := os.WriteFile(commandPath, []byte("installed"), 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)

	if status := readAIModeStatus(commandPath, statePath, now); status == nil || !status.Supported || status.Enabled || status.Until != "" {
		t.Fatalf("missing state reported incorrectly: %+v", status)
	}
	if err := os.WriteFile(statePath, []byte(strconv.FormatInt(now.Add(-time.Second).Unix(), 10)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if status := readAIModeStatus(commandPath, statePath, now); status == nil || status.Enabled || status.Until != "" {
		t.Fatalf("expired state reported incorrectly: %+v", status)
	}
	future := now.Add(time.Minute)
	if err := os.WriteFile(statePath, []byte(strconv.FormatInt(future.Unix(), 10)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if status := readAIModeStatus(commandPath, statePath, now); status == nil || !status.Enabled || status.Until != future.Format(time.RFC3339) {
		t.Fatalf("future state reported incorrectly: %+v", status)
	}
	if status := readAIModeStatus(filepath.Join(root, "missing-command"), statePath, now); status != nil {
		t.Fatalf("unsupported node reported AI mode: %+v", status)
	}
}
