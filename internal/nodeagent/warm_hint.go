package nodeagent

import (
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"

	"vram-governor/internal/wsproto"
)

// writeWarmHint stores the controller's list of models with queued work for
// vram-warm-keeper, which pins their files in RAM ahead of recently used
// ones. Advisory: a write failure only means the keeper keeps its own order.
func writeWarmHint(path string, payload json.RawMessage, log *slog.Logger) {
	var hint wsproto.WarmHintPayload
	if path == "" || json.Unmarshal(payload, &hint) != nil {
		return
	}
	data, _ := json.Marshal(hint)
	tmp := path + ".tmp"
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err == nil {
		if err = os.WriteFile(tmp, data, 0o644); err == nil {
			err = os.Rename(tmp, path)
		}
		if err == nil {
			return
		}
		log.Warn("could not write the warm hint", "path", path, "error", err)
	}
}
