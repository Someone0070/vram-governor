package domain

import (
	"fmt"
	"testing"
)

func TestInstanceSpecIdentityAndCardCounts(t *testing.T) {
	for _, count := range []int{1, 5} {
		s := InstanceSpec{NodeID: "n", ModelID: "m", ModelPath: "/model.gguf", Context: 131072, Slots: 4, CacheTypeK: "q8_0", CacheTypeV: "q8_0", FlashAttention: "on"}
		for i := 0; i < count; i++ {
			s.Cards = append(s.Cards, fmt.Sprintf("n-gpu%d", i))
			s.Devices = append(s.Devices, fmt.Sprintf("CUDA%d", i))
			s.TensorSplit = append(s.TensorSplit, float64(i+1))
		}
		if err := s.Validate(true); err != nil {
			t.Fatal(err)
		}
		if s.InstanceID(1) == s.InstanceID(2) {
			t.Fatal("generation reused identity")
		}
		original := s.Hash()
		s.ExtraArgs = map[string]string{"ubatch-size": "512", "batch-size": "2048"}
		a := s.Hash()
		s.ExtraArgs = map[string]string{"batch-size": "2048", "ubatch-size": "512"}
		if a != s.Hash() || a == original {
			t.Fatal("hash is not canonical")
		}
		s.ExtraArgs["model"] = "arbitrary"
		if s.Validate(true) == nil {
			t.Fatal("model override accepted")
		}
	}
}
