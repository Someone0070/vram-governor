package nodeagent

import (
	"os"
	"testing"
)

// Operator check: VRAM_REAL_STATE=<path> decodes a real command state file.
func TestRealCommandStateDecodes(t *testing.T) {
	path := os.Getenv("VRAM_REAL_STATE")
	if path == "" {
		t.Skip("VRAM_REAL_STATE not set")
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	env, err := decodeCommandState(body)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	t.Logf("decoded version=%d results=%d", env.Version, len(env.State.Results))
}
