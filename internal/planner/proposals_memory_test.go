package planner

import (
	"math"
	"reflect"
	"runtime"
	"testing"
	"unsafe"
)

func TestMarginalProposalIteratorMatchesSortedNeighborhood(t *testing.T) {
	s := sixCards(70)
	want := proposalOrder(s, s.Candidates, 100)
	next := proposalIterator(s, s.Candidates, 100)
	var got []partitionProposal
	for {
		p, ok := next()
		if !ok {
			break
		}
		got = append(got, p)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("iterator order differs: got=%v want=%v", got, want)
	}
}

func TestMemoryProposalTraversalDoesNotRetainQuadraticGraph(t *testing.T) {
	// Derive a stress neighborhood whose compatible pair list alone would exceed
	// the reported 2 GiB incident size, before append's spare capacity is counted.
	size := uint64(unsafe.Sizeof(partitionProposal{}))
	half := int(math.Ceil(math.Sqrt(float64(uint64(2)<<30) / float64(size))))
	n := half + half
	candidates := make([]Placement, n)
	for i := range candidates {
		card := "a"
		if i >= half {
			card = "b"
		}
		candidates[i] = Placement{Model: "m", NodeID: "n", Cards: []string{card}, Slots: 1, DecodeTPS: 1}
	}
	s := Snapshot{Jobs: []Job{{ID: "a", Model: "m", OutputTokens: 1}, {ID: "b", Model: "m", OutputTokens: 1}}, Candidates: candidates}
	ctx := &outageCountingContext{stop: n}
	// Allowance follows the measured input representation, not pair count.
	allowance := uint64(n) * uint64(unsafe.Sizeof(Placement{}))
	b := BeginMeasuredPass(ctx, Resources{MemoryBytes: allowance, CPUShare: float64(runtime.GOMAXPROCS(0))})
	s.budget = b
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	next := proposalIterator(s, candidates, 1)
	_, _ = next()
	runtime.ReadMemStats(&after)
	if after.TotalAlloc-before.TotalAlloc > allowance {
		t.Fatalf("allocated %d exceeds input-derived allowance %d", after.TotalAlloc-before.TotalAlloc, allowance)
	}
	if b.Reason() != "cancelled" {
		t.Fatal("scan ignored work cancellation", b.Reason())
	}
	t.Logf("candidates=%d eager_pair_bytes=%d iterator_allocated=%d ceiling=%d", n, uint64(half)*uint64(half)*size, after.TotalAlloc-before.TotalAlloc, allowance)
}
