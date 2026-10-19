package warmkeeper

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKeeperWatchesEveryRouterOnTheNode(t *testing.T) {
	serve := func(id, status string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"id": id, "status": map[string]any{"value": status, "args": []string{"--model", "/m/" + id + ".gguf"}}}}})
		}))
	}
	gpu0, triple := serve("qwen3.8_4b", "unloaded"), serve("qwen3.8-27b", "loaded")
	defer gpu0.Close()
	defer triple.Close()
	dir := t.TempDir()
	previous := unitDir
	unitDir = dir
	defer func() { unitDir = previous }()
	port := func(s *httptest.Server) string { return s.URL[strings.LastIndex(s.URL, ":")+1:] }
	_ = os.WriteFile(filepath.Join(dir, "llama-server.service"), []byte("ExecStart=/x/llama-server --port 1"), 0o644)
	_ = os.MkdirAll(filepath.Join(dir, "llama-server.service.d"), 0o755)
	_ = os.WriteFile(filepath.Join(dir, "llama-server.service.d", "router.conf"), []byte("ExecStart=\nExecStart=/x/llama-server --port "+port(gpu0)), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "llama-gpus0-1-2.service"), []byte("ExecStart=/x/llama-server --port "+port(triple)), 0o644)

	models, err := fetchAllRouterModels(context.Background(), http.DefaultClient, "auto")
	if err != nil || len(models) != 2 {
		t.Fatalf("models %+v err %v", models, err)
	}
	loaded := map[string]bool{}
	for _, m := range models {
		loaded[m.ID] = m.Loaded
	}
	if !loaded["qwen3.8-27b"] || loaded["qwen3.8_4b"] {
		t.Fatalf("loaded %v: the 3-card router's model must count as used", loaded)
	}
}
