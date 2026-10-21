package capability

import (
	"math"
	"testing"
)

func TestTensorAllocationUsesFreedCapacityAndMeasuredSpeeds(t *testing.T) {
	cards := []string{"a", "b", "c"}
	total := map[string]float64{"a": 24000, "b": 24000, "c": 24000}
	overhead := map[string]Distribution{"a": Measure([]float64{1000, 1000}), "b": Measure([]float64{2000, 2000}), "c": Measure([]float64{3000, 3000})}
	split := TensorAllocation(cards, total, overhead, nil, nil, 0)
	if split[0] != 23000 || split[1] != 22000 || split[2] != 21000 {
		t.Fatal(split)
	}
	speeds := map[string]Distribution{"a": Measure([]float64{300, 300}), "b": Measure([]float64{200, 200}), "c": Measure([]float64{100, 100})}
	refined := TensorAllocation(cards, total, overhead, speeds, nil, 30000)
	if math.Abs(refined[0]-15000) > 1e-8 || math.Abs(refined[1]-10000) > 1e-8 || math.Abs(refined[2]-5000) > 1e-8 {
		t.Fatal(refined)
	}
	constrained := TensorAllocation(cards, total, overhead, speeds, map[string]float64{"a": 20000}, 30000)
	if constrained[0] > 3000 || math.Abs(constrained[0]+constrained[1]+constrained[2]-30000) > 1e-8 {
		t.Fatal(constrained)
	}
}
