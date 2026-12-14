package capability

// PrefixReuseChoice is a measured memory decision for a future instance.
// Unknown full-SWA cost is never extrapolated from sliding-window KV cost.
type PrefixReuseChoice struct {
	ActiveFlags map[string]string `json:"active_flags"`
	SWAFull     bool              `json:"swa_full"`
	Known       bool              `json:"known"`
	Fits        bool              `json:"fits"`
	Reason      string            `json:"reason"`
	Prediction  Prediction        `json:"prediction"`
}

func ChoosePrefixReuse(rows []LoadObservation, identity Identity, cards []string, config Config, free map[string]float64) PrefixReuseChoice {
	flags := map[string]string{}
	for k, v := range config.Flags {
		flags[k] = v
	}
	flags["swa-full"] = "true"
	candidate := config
	candidate.Flags = flags
	p := Fit(rows, identity, cards, candidate).Fits(candidate, free, 0)
	active := map[string]string{}
	for _, k := range []string{"swa-full", "ctx-checkpoints", "checkpoint-min-step", "slot-prompt-similarity", "cache-ram", "cache-idle-slots"} {
		if v, ok := config.Flags[k]; ok {
			active[k] = v
		}
	}
	choice := PrefixReuseChoice{ActiveFlags: active, Known: p.Known, Fits: p.Fits, Prediction: p, Reason: "full SWA memory unmeasured; retain current settings"}
	if p.Known && !p.Fits {
		choice.Reason = "measured full SWA exceeds available memory"
	}
	if p.Known && p.Fits {
		choice.SWAFull = true
		choice.Reason = "measured full SWA fits; apply on next instance creation"
	}
	return choice
}
