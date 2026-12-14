package api

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"vram-governor/internal/store"
)

func TestCapabilityCalibrationImportIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cache.json")
	if err := os.WriteFile(path, []byte(`{"role|gpu0|m|123|456|CUDA0:12288":{"device":"CUDA0","pool":8192,"slots":2,"tg1":40,"pp":1000},"future":{"unsupported":true}}`), 0600); err != nil {
		t.Fatal(err)
	}
	backing := store.NewMemoryStore()
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		got, err := ImportCalibrationFile(ctx, backing, path)
		if err != nil || got.Imported != 1 || got.Skipped != 1 {
			t.Fatalf("%+v %v", got, err)
		}
	}
	rows, err := backing.ListCapability(ctx, store.CapabilityQuery{})
	if err != nil || len(rows) != 2 || rows[0].Load.Source != "calibration" || rows[0].Score != nil {
		t.Fatalf("%+v %v", rows, err)
	}
}
