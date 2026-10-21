package capability

import (
	"math"
	"sort"
)

type Coefficients struct {
	Fixed       float64 `json:"fixed"`
	PerToken    float64 `json:"per_token"`
	PerSlot     float64 `json:"per_slot"`
	Confidence  float64 `json:"confidence"`
	ResidualMiB float64 `json:"residual_mib"`
	Count       int     `json:"count"`
	Method      string  `json:"method"`
}
type Model struct {
	Devices map[string]Coefficients `json:"devices"`
	Limits  []LoadObservation       `json:"-"`
}

func Fit(observations []LoadObservation, identity Identity, cards []string, config Config) Model {
	m := Model{Devices: map[string]Coefficients{}}
	if identity.GGUF.Path == "" || identity.GGUF.Size <= 0 {
		for _, d := range cards {
			m.Devices[d] = Coefficients{Method: "unknown"}
		}
		return m
	}
	var rows []LoadObservation
	for _, o := range observations {
		if o.Identity.Key() != identity.Key() || CardKey(o.Cards) != CardKey(cards) || o.Config.FlagKey() != config.FlagKey() {
			continue
		}
		if o.OOM && o.Outcome == "failed" {
			m.Limits = append(m.Limits, o)
		}
		if o.Outcome == "loaded" && !o.MemoryIncomplete && o.Config.Context > 0 && o.Config.Slots > 0 {
			rows = append(rows, o)
		}
	}
	for _, d := range cards {
		var samples []LoadObservation
		distinct := map[[2]int]bool{}
		c := Coefficients{Method: "unknown"}
		for _, o := range rows {
			b, ok := o.Buffers[d]
			if !ok || b.Total() <= 0 {
				continue
			}
			samples = append(samples, o)
			distinct[[2]int{o.Config.Context, o.Config.Slots}] = true
			c.Fixed += b.Model + b.Output + b.Compute
			kv, state := b.KV, b.RS+b.SWAKV
			// Full SWA allocates sliding-layer KV across context positions,
			// rather than a fixed sliding window per sequence.
			if normalizeCapabilityBool(o.Config.Flags["swa-full"]) == "true" {
				kv += b.SWAKV
				state = b.RS
			}
			c.PerToken += kv / float64(o.Config.Context)
			c.PerSlot += state / float64(o.Config.Slots)
		}
		c.Count = len(samples)
		if c.Count == 0 {
			m.Devices[d] = c
			continue
		}
		n := float64(c.Count)
		c.Fixed /= n
		c.PerToken /= n
		c.PerSlot /= n
		c.Method = "structural"
		c.Confidence = 1 / (1 + 1/math.Sqrt(n))
		if len(distinct) >= 3 {
			if beta, ok := leastSquares(samples, d); ok {
				c.Fixed, c.PerToken, c.PerSlot = beta[0], beta[1], beta[2]
				c.Method = "least_squares"
				c.Confidence = 1 / (1 + 1/math.Sqrt(float64(len(distinct))))
			}
		}
		var sum float64
		for _, o := range samples {
			e := c.Fixed + c.PerToken*float64(o.Config.Context) + c.PerSlot*float64(o.Config.Slots) - o.Buffers[d].Total()
			sum += e * e
		}
		c.ResidualMiB = math.Sqrt(sum / n)
		c.Confidence /= 1 + c.ResidualMiB/math.Max(c.Fixed, math.SmallestNonzeroFloat64)
		m.Devices[d] = c
	}
	return m
}

// Pivoting rejects collinear context/slot samples instead of inventing coefficients.
func leastSquares(rows []LoadObservation, device string) ([3]float64, bool) {
	var a [3][4]float64
	for _, o := range rows {
		x := [3]float64{1, float64(o.Config.Context), float64(o.Config.Slots)}
		for i := 0; i < 3; i++ {
			for j := 0; j < 3; j++ {
				a[i][j] += x[i] * x[j]
			}
			a[i][3] += x[i] * o.Buffers[device].Total()
		}
	}
	for i := 0; i < 3; i++ {
		p := i
		for j := i + 1; j < 3; j++ {
			if math.Abs(a[j][i]) > math.Abs(a[p][i]) {
				p = j
			}
		}
		scale := 0.0
		for k := i; k < len(a[p])-1; k++ {
			scale = math.Max(scale, math.Abs(a[p][k]))
		}
		roundoff := math.Nextafter(scale, math.Inf(1)) - scale
		if math.Abs(a[p][i]) <= roundoff {
			return [3]float64{}, false
		}
		a[i], a[p] = a[p], a[i]
		v := a[i][i]
		for k := i; k < 4; k++ {
			a[i][k] /= v
		}
		for j := 0; j < 3; j++ {
			if j == i {
				continue
			}
			v = a[j][i]
			for k := i; k < 4; k++ {
				a[j][k] -= v * a[i][k]
			}
		}
	}
	b := [3]float64{a[0][3], a[1][3], a[2][3]}
	for i, v := range b {
		if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return b, false
		}
		b[i] = math.Max(0, v)
	}
	return b, true
}
func (m Model) Fits(c Config, free map[string]float64, headroom float64) Prediction {
	p := Prediction{Devices: map[string]DevicePrediction{}, Fits: true, Known: len(m.Devices) > 0, Confidence: 1}
	for d, b := range m.Devices {
		available, ok := free[d]
		known := b.Count > 0 && c.Context > 0 && c.Slots > 0 && ok && headroom >= 0
		v := b.Fixed + b.PerToken*float64(c.Context) + b.PerSlot*float64(c.Slots)
		distribution := Distribution{Mean: v, Spread: b.ResidualMiB, Count: b.Count}
		dp := DevicePrediction{Distribution: distribution, MiB: v, Known: known, Fits: known && v+headroom <= available, Confidence: b.Confidence}
		for _, limit := range m.Limits {
			f, has := limit.FreeMiB[d]
			if has && ok && available <= f && c.Context >= limit.Config.Context && c.Slots >= limit.Config.Slots {
				dp.Fits = false
			}
		}
		p.Devices[d] = dp
		p.Fits = p.Fits && dp.Fits
		p.Known = p.Known && known
		p.Confidence = math.Min(p.Confidence, b.Confidence)
	}
	if !p.Known {
		p.Fits = false
		p.Confidence = 0
	}
	return p
}

// The machine integer range bounds zero-growth fits without a policy ceiling.
func (m Model) maximum(c Config, free map[string]float64, headroom float64, context bool) int {
	lo, hi := 0, int(^uint(0)>>1)
	for lo < hi {
		mid := lo + (hi-lo)/2 + (hi-lo)%2
		q := c
		if context {
			q.Context = mid
		} else {
			q.Slots = mid
		}
		if m.Fits(q, free, headroom).Fits {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}
func (m Model) MaxContext(slots int, c Config, free map[string]float64, headroom float64) int {
	c.Slots = slots
	return m.maximum(c, free, headroom, true)
}
func (m Model) MaxSlots(context int, c Config, free map[string]float64, headroom float64) int {
	c.Context = context
	return m.maximum(c, free, headroom, false)
}
func LoadTimes(rows []LoadObservation) map[string]float64 {
	by := map[string][]float64{}
	for _, o := range rows {
		if o.Outcome == "loaded" && o.WallSeconds > 0 && (o.Tier == "ram" || o.Tier == "disk") {
			by[o.Tier] = append(by[o.Tier], o.WallSeconds)
		}
	}
	out := map[string]float64{}
	for k, v := range by {
		out[k] = quantile(v, 0.5)
	}
	return out
}
func quantile(v []float64, q float64) float64 {
	if len(v) == 0 {
		return 0
	}
	v = append([]float64(nil), v...)
	sort.Float64s(v)
	pos := q * float64(len(v)-1)
	i := int(pos)
	if i+1 == len(v) {
		return v[i]
	}
	return v[i] + (v[i+1]-v[i])*(pos-float64(i))
}
func ScoreLoad(prior []LoadObservation, o LoadObservation) Score {
	p := Fit(prior, o.Identity, o.Cards, o.Config).Fits(o.Config, o.FreeMiB, 0)
	s := Score{Prediction: p, Devices: map[string]DeviceScore{}, ActualFits: o.Outcome == "loaded", Scored: p.Known && (o.Outcome == "loaded" || o.Outcome == "failed")}
	s.Correct = s.Scored && p.Fits == s.ActualFits
	for d, v := range p.Devices {
		b, ok := o.Buffers[d]
		if o.MemoryIncomplete || !v.Known || !ok || b.Total() <= 0 || o.Outcome != "loaded" {
			continue
		}
		actual := b.Total()
		e := math.Abs(v.MiB - actual)
		s.Devices[d] = DeviceScore{v.MiB, actual, e, 100 * (v.MiB - actual) / actual}
	}
	return s
}

type RollingScore struct {
	Count             int     `json:"count"`
	CorrectShare      float64 `json:"correct_share"`
	MedianAbsoluteMiB float64 `json:"median_absolute_mib"`
	P90AbsoluteMiB    float64 `json:"p90_absolute_mib"`
}

func Rolling(scores []Score) RollingScore {
	if len(scores) > 50 {
		scores = scores[len(scores)-50:]
	}
	r := RollingScore{}
	var errors []float64
	for _, s := range scores {
		if !s.Scored {
			continue
		}
		r.Count++
		if s.Correct {
			r.CorrectShare++
		}
		for _, d := range s.Devices {
			errors = append(errors, d.AbsoluteMiB)
		}
	}
	if r.Count > 0 {
		r.CorrectShare /= float64(r.Count)
	}
	r.MedianAbsoluteMiB = quantile(errors, .5)
	r.P90AbsoluteMiB = quantile(errors, .9)
	return r
}

type SpeedPoint struct {
	Model       string       `json:"model"`
	TargetID    string       `json:"target_id"`
	Concurrency int          `json:"concurrency"`
	PromptTPS   float64      `json:"prompt_tps"`
	DecodeTPS   float64      `json:"decode_tps"`
	Count       int          `json:"count"`
	Decode      Distribution `json:"decode_distribution"`
	Prompt      Distribution `json:"prompt_distribution"`
}

func SpeedCurve(rows []SpeedObservation) []SpeedPoint {
	type key struct {
		model, target string
		n             int
	}
	m := map[key]SpeedPoint{}
	for _, o := range rows {
		if o.Curve || o.Concurrency < 1 {
			continue
		}
		k := key{o.Model, o.TargetID, o.Concurrency}
		p := m[k]
		p.Model, p.TargetID, p.Concurrency = o.Model, o.TargetID, o.Concurrency
		p.PromptTPS += o.PromptTPS
		p.DecodeTPS += o.DecodeTPS
		p.Count++
		m[k] = p
	}
	out := []SpeedPoint{}
	for _, p := range m {
		var decode, prompt []float64
		for _, o := range rows {
			if !o.Curve && o.Model == p.Model && o.TargetID == p.TargetID && o.Concurrency == p.Concurrency {
				if o.DecodeTPS > 0 {
					decode = append(decode, o.DecodeTPS)
				}
				if o.PromptTPS > 0 {
					prompt = append(prompt, o.PromptTPS)
				}
			}
		}
		p.Decode, p.Prompt = Measure(decode), Measure(prompt)
		p.PromptTPS /= float64(p.Count)
		p.DecodeTPS /= float64(p.Count)
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Model != b.Model {
			return a.Model < b.Model
		}
		if a.TargetID != b.TargetID {
			return a.TargetID < b.TargetID
		}
		return a.Concurrency < b.Concurrency
	})
	return out
}
