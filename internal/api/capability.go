package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func (s *Server) capabilityStore() (store.CapabilityStore, bool) {
	backing, ok := s.workloadStore.(store.CapabilityStore)
	return backing, ok
}
func capabilityID(o capability.LoadObservation) string {
	b, _ := json.Marshal(struct {
		Node, Target, Model string
		Start, End          time.Time
	}{o.NodeID, o.TargetID, o.Model, o.StartedAt, o.FinishedAt})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func (s *Server) recordCapability(ctx context.Context, nodeID string, o capability.LoadObservation) error {
	if o.NodeID != nodeID || !strings.HasPrefix(o.TargetID, nodeID+"-") {
		return fmt.Errorf("load observation node/target mismatch")
	}
	for _, card := range o.Cards {
		if !strings.HasPrefix(card, nodeID+"-gpu") {
			return fmt.Errorf("load observation card mismatch")
		}
	}
	if o.Outcome != "loaded" && o.Outcome != "failed" {
		return fmt.Errorf("invalid load outcome")
	}
	if o.StartedAt.IsZero() || o.FinishedAt.Before(o.StartedAt) {
		return fmt.Errorf("invalid load window")
	}
	backing, ok := s.capabilityStore()
	if !ok {
		return fmt.Errorf("capability store unavailable")
	}
	// Serialize predict-before-append across node sessions, including shared card sets.
	s.capabilityMu.Lock()
	defer s.capabilityMu.Unlock()
	var prior []capability.LoadObservation
	id := capabilityID(o)
	duplicate := false
	err := store.WalkCapability(ctx, backing, store.CapabilityQuery{Identity: o.Identity.Key(), CardSet: capability.CardKey(o.Cards), Kind: "load"}, func(r capability.Record) {
		if r.ID == id {
			duplicate = true
		}
		if r.Load != nil {
			prior = append(prior, *r.Load)
		}
	})
	if err != nil {
		return err
	}
	if duplicate {
		return nil
	}
	score := capability.ScoreLoad(prior, o)
	record := capability.Record{ID: id, At: o.FinishedAt, Kind: "load", Load: &o, Score: &score}
	if err := backing.AppendCapability(ctx, record); err != nil {
		return err
	}
	s.log.Info("capability shadow score", "node_id", nodeID, "target_id", o.TargetID, "model", o.Model, "prediction", score.Prediction, "actual_buffers", o.Buffers, "score", score)
	return nil
}

type capabilityView struct {
	PrefixReuse      capability.PrefixReuseChoice `json:"prefix_reuse"`
	Nodes            []planner.Node               `json:"nodes,omitempty"`
	Targets          []planner.Placement          `json:"targets,omitempty"`
	CombinedCurve    []capability.SpeedPoint      `json:"combined_speed_curve,omitempty"`
	Model            string                       `json:"model"`
	Identity         capability.Identity          `json:"identity"`
	Cards            []string                     `json:"cards"`
	Config           capability.Config            `json:"config"`
	Fit              capability.Model             `json:"fit"`
	ObservationCount int                          `json:"observation_count"`
	LoadTime         map[string]float64           `json:"load_time_by_tier"`
	SpeedCurve       []capability.SpeedPoint      `json:"speed_curve"`
	Score            capability.RollingScore      `json:"rolling_prediction_score"`
}

func (s *Server) capabilityViews(ctx context.Context) ([]capabilityView, error) {
	backing, ok := s.capabilityStore()
	if !ok {
		return nil, fmt.Errorf("capability store unavailable")
	}
	groups := map[string][]capability.LoadObservation{}
	scores := map[string][]capability.Score{}
	var allLoads []capability.LoadObservation
	var speeds []capability.SpeedObservation
	err := store.WalkCapability(ctx, backing, store.CapabilityQuery{}, func(r capability.Record) {
		if r.Speed != nil {
			speeds = append(speeds, *r.Speed)
		}
		if r.Load == nil {
			return
		}
		o := *r.Load
		allLoads = append(allLoads, o)
		k := o.Identity.Key() + "|" + capability.CardKey(o.Cards) + "|" + o.Config.FlagKey()
		groups[k] = append(groups[k], o)
		if r.Score != nil {
			scores[k] = append(scores[k], *r.Score)
		}
	})
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := []capabilityView{}
	for _, k := range keys {
		rows := groups[k]
		o := rows[len(rows)-1]
		var related []capability.SpeedObservation
		targets := map[string]bool{}
		for _, row := range rows {
			targets[row.TargetID] = true
		}
		for _, v := range speeds {
			if v.Model == o.Model && targets[v.TargetID] {
				related = append(related, v)
			}
		}
		out = append(out, capabilityView{PrefixReuse: capability.ChoosePrefixReuse(allLoads, o.Identity, o.Cards, o.Config, o.FreeMiB), CombinedCurve: planner.CombinedCurve(related), Model: o.Model, Identity: o.Identity, Cards: o.Cards, Config: o.Config, Fit: capability.Fit(rows, o.Identity, o.Cards, o.Config), ObservationCount: len(rows), LoadTime: capability.LoadTimes(rows), SpeedCurve: capability.SpeedCurve(related), Score: capability.Rolling(scores[k])})
	}
	// Include inventory even when only a few card sets have memory fits.
	// plansim reads this through planner.CapabilityView for both policies.
	var inventory []planner.Node
	nodes, err := s.nodes.ListNodes(ctx)
	if err != nil {
		return nil, err
	}
	for _, n := range nodes {
		pn := planner.Node{ID: n.ID}
		for _, c := range n.Accelerators {
			pn.Cards = append(pn.Cards, planner.Card{ID: c.ID, TotalMiB: float64(c.VRAMTotalMB), FreeMiB: float64(c.VRAMTotalMB)})
		}
		inventory = append(inventory, pn)
	}
	var targets []planner.Placement
	if s.workloads != nil {
		snapshot, err := s.workloads.PlannerSnapshot(ctx)
		if err != nil {
			return nil, err
		}
		targets = append(targets, snapshot.Candidates...)
		targets = append(targets, snapshot.Placements...)
		// Preserve identity/cards even for unavailable or unmeasured runtimes.
		seen := map[string]bool{}
		for _, p := range targets {
			seen[p.ID] = true
		}
		for _, target := range s.workloads.Targets() {
			if seen[target.ID] {
				continue
			}
			cards := append([]string(nil), target.CompanionAcceleratorIDs...)
			if target.AcceleratorID != "" {
				cards = append(cards, target.AcceleratorID)
			}
			targets = append(targets, planner.Placement{ID: target.ID, NodeID: target.NodeID, Cards: cards, SpeedUnknown: true, LoadSeconds: -1, LoadEvidence: "unknown:disk"})
			seen[target.ID] = true
		}
		if backing, ok := s.workloadStore.(store.InstanceStore); ok {
			instances, err := backing.ListInstances(ctx)
			if err != nil {
				return nil, err
			}
			for _, instance := range instances {
				if !seen[instance.TargetID] {
					targets = append(targets, planner.Placement{ID: instance.TargetID, NodeID: instance.NodeID, Cards: append([]string(nil), instance.Spec.Cards...), SpeedUnknown: true, LoadSeconds: -1, LoadEvidence: "unknown:disk"})
				}
			}
		}
	}
	if len(inventory) > 0 || len(targets) > 0 {
		if len(out) == 0 {
			out = append(out, capabilityView{})
		}
		out[0].Nodes = inventory
		out[0].Targets = targets
	}
	return out, nil
}
func (s *Server) handleCapability(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	views, err := s.capabilityViews(r.Context())
	if err != nil {
		writeJSON(w, 503, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, views)
}
func (s *Server) handleCapabilityPredict(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	q := r.URL.Query()
	context, err := strconv.Atoi(q.Get("context"))
	if err != nil || context <= 0 {
		writeJSON(w, 400, map[string]string{"error": "positive context required"})
		return
	}
	slots, err := strconv.Atoi(q.Get("slots"))
	if err != nil || slots <= 0 || q.Get("model") == "" || q.Get("targets") == "" {
		writeJSON(w, 400, map[string]string{"error": "model, targets, positive slots required"})
		return
	}
	mtp := q.Get("mtp")
	if mtp != "" && mtp != "true" && mtp != "false" && mtp != "on" && mtp != "off" && mtp != "1" && mtp != "0" {
		writeJSON(w, 400, map[string]string{"error": "invalid mtp"})
		return
	}
	views, err := s.capabilityViews(r.Context())
	if err != nil {
		writeJSON(w, 503, map[string]string{"error": err.Error()})
		return
	}
	selected := map[string]bool{}
	for _, v := range strings.Split(q.Get("targets"), ",") {
		selected[v] = true
	}
	free := map[string]float64{}
	nodes, err := s.nodes.ListNodes(r.Context())
	if err != nil {
		writeJSON(w, 503, map[string]string{"error": err.Error()})
		return
	}
	for _, node := range nodes {
		for _, gpu := range node.Accelerators {
			free[gpu.ID] = float64(gpu.VRAMFreeMB)
		}
	}
	sets := map[string]bool{}
	if s.workloads != nil {
		for _, target := range s.workloads.Targets() {
			if selected[target.ID] {
				cards := append([]string{target.AcceleratorID}, target.CompanionAcceleratorIDs...)
				sets[capability.CardKey(cards)] = true
			}
		}
	}
	if len(sets) == 0 {
		var cards []string
		for target := range selected {
			cards = append(cards, target)
		}
		sets[capability.CardKey(cards)] = true
	}
	out := []map[string]any{}
	for _, v := range views {
		if v.Model != q.Get("model") || !sets[capability.CardKey(v.Cards)] {
			continue
		}
		c := v.Config
		c.Context, c.Slots = context, slots
		if mtp != "" {
			desired := "false"
			if mtp == "true" || mtp == "on" || mtp == "1" {
				desired = "true"
			}
			if c.MTPState() != desired {
				continue
			}
		}
		out = append(out, map[string]any{"model": v.Model, "identity": v.Identity, "cards": v.Cards, "config": c, "prediction": v.Fit.Fits(c, free, 0), "max_context": v.Fit.MaxContext(slots, c, free, 0), "max_slots": v.Fit.MaxSlots(context, c, free, 0)})
	}
	if len(out) == 0 {
		writeJSON(w, 200, map[string]any{"known": false, "reason": "no observations for model/card set/flags"})
		return
	}
	writeJSON(w, 200, out)
}
