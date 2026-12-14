package workloads

import (
	"context"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/store"
)

func TestResolveInstanceSelectsOnlyMeasuredPrefixFit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		measured bool
		free     float64
		explicit bool
		want     string
	}{
		{"unmeasured", false, 20000, false, ""},
		{"fits", true, 20000, false, "true"},
		{"too large", true, 100, false, ""},
		{"operator off", true, 20000, true, "false"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			backing := store.NewMemoryStore()
			m := NewManager(quietLogger(), backing, time.Second)
			resolved := instanceTestResolved(1)
			resolved.FreeMiB["n-gpu0"] = tc.free
			input := resolved.Spec
			if tc.explicit {
				input.ExtraArgs = map[string]string{"swa-full": "false"}
				resolved.Spec.ExtraArgs = input.ExtraArgs
			}
			if tc.measured {
				full := resolved.Spec
				full.ExtraArgs = map[string]string{"swa-full": "true"}
				row := capability.LoadObservation{Identity: resolved.Identity, Model: "m", Cards: full.Cards, Config: full.CapabilityConfig(), Outcome: "loaded", Buffers: map[string]capability.Buffers{"n-gpu0": {Model: 1000, KV: 4096}}}
				if err := backing.AppendCapability(ctx, capability.Record{ID: "full", At: time.Now(), Kind: "load", Load: &row}); err != nil {
					t.Fatal(err)
				}
			}
			m.nodeControl = func(context.Context, string, string, map[string]any, string) (map[string]any, error) {
				var out map[string]any
				err := instanceDecode(resolved, &out)
				return out, err
			}
			result, err := m.ResolveInstance(ctx, input, "resolve")
			if err != nil {
				t.Fatal(err)
			}
			if result.Spec.ExtraArgs["swa-full"] != tc.want {
				t.Fatalf("choice: %+v", result.Spec.ExtraArgs)
			}
			// Selection does not mutate the caller's reviewed spec.
			if !tc.explicit && input.ExtraArgs["swa-full"] != "" {
				t.Fatal("input flags mutated")
			}
			if err := result.Spec.Validate(true); err != nil {
				t.Fatal(err)
			}
		})
	}
}
