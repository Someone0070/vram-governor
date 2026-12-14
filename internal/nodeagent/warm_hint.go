package nodeagent

import (
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"vram-governor/internal/warmkeeper"

	"vram-governor/internal/wsproto"
)

// writeWarmHint atomically publishes the controller's ranked RAM demand and
// parked KV accounting. A failure leaves the previous complete hint in place.
func writeWarmHint(path string, payload json.RawMessage, log *slog.Logger) {
	var hint wsproto.WarmHintPayload
	if path == "" || json.Unmarshal(payload, &hint) != nil {
		return
	}
	if log == nil {
		log = slog.Default()
	}
	if err := writeWarmHintFile(path, hint); err != nil {
		log.Warn("could not write the warm hint", "path", path, "error", err)
	}
}

func writeWarmHintFile(path string, hint wsproto.WarmHintPayload) error {
	data, err := json.Marshal(hint)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".warm-hint-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Chmod(0o644); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

// readWarmStatus reports the keeper's bounded status file with every sample.
func readWarmStatus(path string) json.RawMessage {
	if path == "" {
		path = "/run/vram-warm-keeper/status.json"
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 1<<20))
	if err != nil {
		return nil
	}
	var status warmkeeper.Status
	if json.Unmarshal(data, &status) != nil {
		return nil
	}
	normalized, _ := json.Marshal(status)
	return normalized
}
