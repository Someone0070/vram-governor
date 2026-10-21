package planner

// Equal jobs have equal insertion costs at a given measured placement and
// queue length. Store only those scalar costs for this search, never timelines,
// snapshots or job slices. Heterogeneous and cache-affine jobs use exact drains.
type replicaCostKey struct {
	placement string
	count     int
}
type replicaCostCache struct {
	uniform map[string]bool
	costs   map[replicaCostKey]float64
}

func newReplicaCosts(jobs []Job) *replicaCostCache {
	c := &replicaCostCache{uniform: map[string]bool{}, costs: map[replicaCostKey]float64{}}
	first := map[string]Job{}
	for _, j := range jobs {
		a, exists := first[j.Model]
		if !exists {
			first[j.Model] = j
			c.uniform[j.Model] = true
			a = j
		}
		if j.Running || j.PromptByPlacement != nil || j.Context != a.Context || j.PromptTokens != a.PromptTokens || j.OutputTokens != a.OutputTokens || j.ServiceSeconds != a.ServiceSeconds || j.Priority != a.Priority {
			c.uniform[j.Model] = false
		}
	}
	return c
}
