package store

import (
	"context"
	"os"
	"testing"
	"time"
)

// Operator check against a COPY of production: VRAM_PRUNE_DSN=<dsn of the copy>.
func TestPruneRealCopy(t *testing.T) {
	dsn := os.Getenv("VRAM_PRUNE_DSN")
	if dsn == "" {
		t.Skip("VRAM_PRUNE_DSN not set")
	}
	ctx := context.Background()
	p, err := OpenPostgresWorkloadStore(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var totalC, totalT int64
	var worst time.Duration
	for i := 0; i < 2000; i++ {
		s := time.Now()
		r, err := p.PruneControllerHistory(ctx, time.Now().UTC(), 250)
		d := time.Since(s)
		worst = max(worst, d)
		if err != nil {
			t.Fatalf("prune batch %d after %s: %v", i, d, err)
		}
		totalC += r.NodeCommands
		totalT += r.ResidencyTransitions
		if i < 3 || i%40 == 0 {
			t.Logf("batch %d: %s commands=%d transitions=%d", i, d, r.NodeCommands, r.ResidencyTransitions)
		}
		if r.NodeCommands == 0 && r.ResidencyTransitions == 0 {
			t.Logf("done after %d batches", i+1)
			break
		}
	}
	t.Logf("pruned commands=%d transitions=%d in %s, worst batch %s", totalC, totalT, time.Since(start), worst)
}
