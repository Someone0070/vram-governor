package store

import (
	"context"
	"sort"
	"strings"
	"time"

	"vram-governor/internal/domain"
)

// DurationEvidenceSamples resolves the upper five percent of a p95 estimate.
// Command waits use the maximum of these recent samples; progress uses p95.
const DurationEvidencePercentile = 95
const DurationEvidenceSamples = 100 / (100 - DurationEvidencePercentile)

// ControllerHistoryLimit is the largest supported admin history page.
const ControllerHistoryLimit = 1000

// FleetHistoryWindow is the longest window offered by the fleet reader.
// Trace exports expose this load-history boundary; workload traces survive.
const FleetHistoryWindow = 24 * time.Hour

type ControllerRetentionResult struct {
	NodeCommands         int64 `json:"node_commands_deleted"`
	ResidencyTransitions int64 `json:"residency_transitions_deleted"`
}

// ControllerHistoryStore deletes at most batchSize rows from each journal.
type ControllerHistoryStore interface {
	PruneControllerHistory(context.Context, time.Time, int) (ControllerRetentionResult, error)
}

func unsettledCommand(c *domain.NodeCommand) bool {
	return (c.Status != domain.NodeCommandSucceeded && c.Status != domain.NodeCommandFailed && c.Status != domain.NodeCommandExpired) || (c.Command == "switch_runtime_profile" && c.Status == domain.NodeCommandExpired && c.Attempts > 0) || c.Status == domain.NodeCommandQueued || c.Status == domain.NodeCommandSent || c.Uncertain ||
		(c.Status != domain.NodeCommandSucceeded && (c.CompletedAt == nil || strings.HasPrefix(c.Error, "unresolved") || strings.HasPrefix(c.Error, "runtime profile observation rejected")))
}
func protectedTransition(t *domain.ResidencyTransition) bool {
	return (t.Status != domain.ResidencyTransitionSucceeded && t.Status != domain.ResidencyTransitionFailed) ||
		t.ProjectionRepairPending || (t.Status == domain.ResidencyTransitionFailed && (t.FinishedAt == nil || strings.HasPrefix(t.Error, "unresolved")))
}
func durationCommand(c *domain.NodeCommand) bool {
	return c.Status == domain.NodeCommandSucceeded && !c.Uncertain && c.SentAt != nil && c.CompletedAt != nil
}
func recentCommands(rows []*domain.NodeCommand) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].CreatedAt.Equal(rows[j].CreatedAt) {
			return rows[i].ID > rows[j].ID
		}
		return rows[i].CreatedAt.After(rows[j].CreatedAt)
	})
}
func profileWindow(rows []*domain.NodeCommand) map[string]bool {
	keep := map[string]bool{}
	latest := map[string]time.Time{}
	for _, c := range rows {
		if c.Command != "switch_runtime_profile" {
			continue
		}
		if unsettledCommand(c) {
			keep[c.ID] = true
			continue
		}
		if c.Status != domain.NodeCommandSucceeded {
			continue
		}
		target, _ := c.Args["target_id"].(string)
		key := c.NodeID + "\x00" + target
		if c.CreatedAt.After(latest[key]) {
			latest[key] = c.CreatedAt
		}
	}
	// Equal-time conflicting successes are evidence of ambiguity to the guard.
	for _, c := range rows {
		target, _ := c.Args["target_id"].(string)
		if c.Command == "switch_runtime_profile" && c.Status == domain.NodeCommandSucceeded && c.CreatedAt.Equal(latest[c.NodeID+"\x00"+target]) {
			keep[c.ID] = true
		}
	}
	return keep
}

// transitionWindow is shared by targeted readers and retention. Recovery and
// admission need all unsettled rows. Progress/runtime recovery use the latest
// p95-sized successful sample per direction. Hot fencing needs the latest
// finished row, so an unload supersedes a load inside its grace period.
// Registration needs each fingerprint's maximum generation; allocation needs
// the maximum fence. Planner dispersion needs the last two observations.
func transitionWindow(rows []*domain.ResidencyTransition) map[string]bool {
	return selectTransitionWindow(rows, true)
}

func selectTransitionWindow(rows []*domain.ResidencyTransition, anchors bool) map[string]bool {
	keep := map[string]bool{}
	counts, samples := map[string]int{}, map[string]int{}
	latestEnd := map[string]*domain.ResidencyTransition{}
	fences := map[string]*domain.ResidencyTransition{}
	generations := map[string]*domain.ResidencyTransition{}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].CreatedAt.Equal(rows[j].CreatedAt) {
			return rows[i].ID > rows[j].ID
		}
		return rows[i].CreatedAt.After(rows[j].CreatedAt)
	})
	for _, t := range rows {
		k := t.TargetID + "\x00" + t.Model
		if protectedTransition(t) {
			keep[t.ID] = true
		}
		counts[k]++
		if counts[k] <= 2 {
			keep[t.ID] = true
		}
		if t.FinishedAt != nil && (latestEnd[k] == nil || t.FinishedAt.After(*latestEnd[k].FinishedAt)) {
			latestEnd[k] = t
		}
		if anchors && (fences[k] == nil || t.FencingToken > fences[k].FencingToken) {
			fences[k] = t
		}
		g := k + "\x00" + t.ExecutionFingerprint
		if anchors && (generations[g] == nil || t.TargetGeneration > generations[g].TargetGeneration) {
			generations[g] = t
		}
		if t.Status == domain.ResidencyTransitionSucceeded && t.StartedAt != nil && t.FinishedAt != nil {
			d := k + "\x00" + string(t.FromTier) + "\x00" + string(t.ToTier)
			samples[d]++
			if samples[d] <= DurationEvidenceSamples {
				keep[t.ID] = true
			}
		}
	}
	for _, group := range []map[string]*domain.ResidencyTransition{latestEnd, fences, generations} {
		for _, t := range group {
			keep[t.ID] = true
		}
	}
	return keep
}

func (m *MemoryStore) ListNodeCommandDurationSamples(ctx context.Context, nodeID, command string) ([]*domain.NodeCommand, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var rows []*domain.NodeCommand
	for _, c := range m.nodeCommands {
		if c.NodeID == nodeID && c.Command == command && durationCommand(c) {
			rows = append(rows, c)
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].CompletedAt.Equal(*rows[j].CompletedAt) {
			return rows[i].ID > rows[j].ID
		}
		return rows[i].CompletedAt.After(*rows[j].CompletedAt)
	})
	if len(rows) > DurationEvidenceSamples {
		rows = rows[:DurationEvidenceSamples]
	}
	out := make([]*domain.NodeCommand, 0, len(rows))
	for _, c := range rows {
		out = append(out, cloneNodeCommand(c))
	}
	return out, nil
}
func (m *MemoryStore) ListRuntimeProfileCommandHistory(ctx context.Context, nodeID string) ([]*domain.NodeCommand, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var rows []*domain.NodeCommand
	for _, c := range m.nodeCommands {
		if c.NodeID == nodeID {
			rows = append(rows, c)
		}
	}
	keep := profileWindow(rows)
	var out []*domain.NodeCommand
	for _, c := range rows {
		if keep[c.ID] {
			out = append(out, cloneNodeCommand(c))
		}
	}
	recentCommands(out)
	return out, nil
}

// Read only schema-owned reference fields. In particular, do not marshal a
// workload's request or image payload just to discover its transition IDs.
func historyStrings(v any, refs map[string]bool) {
	add := func(s string) {
		if s != "" {
			refs[s] = true
		}
	}
	switch x := v.(type) {
	case *domain.Workload:
		if x.Plan != nil {
			for _, id := range x.Plan.ResidencyTransitionIDs {
				add(id)
			}
		}
	case PlannerAction:
		add(x.ID)
	case *domain.ResidencyTransition:
		add(x.ID)
		add(x.IdempotencyKey)
	case *domain.NodeCommand:
		add(x.ID)
		add(x.IdempotencyKey)
		add(x.ReconcilesCommandID)
		for _, key := range []string{"original_command_id", "original_idempotency_key", "command_id", "transition_id", "idempotency_key"} {
			if s, ok := x.Args[key].(string); ok {
				add(s)
			}
		}
	case *LLMCheckpointOperation:
		add(x.ID)
		add(x.IdempotencyKey)
		add(x.CleanupOperationID)
		add(x.CompensationOf)
	case *LLMDisplacementOperation:
		add(x.ID)
		add(x.IdempotencyKey)
		for _, i := range x.CommandIntents {
			add(i.CommandID)
		}
		for _, r := range x.ObservedResults {
			add(r.CommandID)
		}
	}
}

// Released checkpoints can still resume; final operations may still own
// cleanup or recovery custody until those independent states settle.
func activeCheckpointHistory(o *LLMCheckpointOperation) bool {
	return !llmCheckpointPhaseIsFinal(o.Phase) || (o.CleanupState != "" && o.CleanupState != "confirmed") ||
		(o.RecoveryState != "" && o.RecoveryState != "adopted" && o.RecoveryState != "requeued" && o.RecoveryState != "terminalized")
}

func (m *MemoryStore) PruneControllerHistory(ctx context.Context, now time.Time, batchSize int) (ControllerRetentionResult, error) {
	var result ControllerRetentionResult
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if batchSize <= 0 {
		return result, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	pass := m.prepareControllerHistoryLocked(now)
	return m.pruneControllerHistoryBatchLocked(now, batchSize, pass), nil
}

// Protection and candidate discovery are pass preparation, separate from bounded
// deletion work. The memory adapter holds its mutex across both phases.
type controllerHistoryPass struct {
	commands, transitions                 []string
	preparedRows                          int
	examinedCommands, examinedTransitions int
}

func (m *MemoryStore) prepareControllerHistoryLocked(now time.Time) *controllerHistoryPass {
	pass := &controllerHistoryPass{}
	var commands []*domain.NodeCommand
	var transitions []*domain.ResidencyTransition
	for _, c := range m.nodeCommands {
		commands = append(commands, c)
	}
	for _, t := range m.transitions {
		transitions = append(transitions, t)
	}
	ck := profileWindow(commands)
	tk := transitionWindow(transitions)
	refs := map[string]bool{}
	recentCommands(commands)
	counts := map[string]int{}
	samples := append([]*domain.NodeCommand(nil), commands...)
	sort.Slice(samples, func(i, j int) bool {
		if samples[i].CompletedAt == nil {
			return false
		}
		if samples[j].CompletedAt == nil {
			return true
		}
		if samples[i].CompletedAt.Equal(*samples[j].CompletedAt) {
			return samples[i].ID > samples[j].ID
		}
		return samples[i].CompletedAt.After(*samples[j].CompletedAt)
	})
	sc := map[string]int{}
	for _, c := range samples {
		if durationCommand(c) {
			k := c.NodeID + "\x00" + c.Command
			sc[k]++
			if sc[k] <= DurationEvidenceSamples {
				ck[c.ID] = true
			}
		}
	}
	for _, c := range commands {
		counts[c.NodeID]++
		if counts[c.NodeID] <= ControllerHistoryLimit || unsettledCommand(c) || !c.ExpiresAt.Before(now) {
			ck[c.ID] = true
		}
	}
	for _, t := range transitions {
		if lease := m.leases[t.LeaseOriginAcceleratorID]; lease != nil && lease.WorkloadID == t.LeaseOriginWorkloadID && lease.FencingToken == t.LeaseOriginFencingToken && !lease.ExpiresAt.Before(now) {
			tk[t.ID] = true
		}
	}
	for i, t := range transitions {
		if i < ControllerHistoryLimit || (t.FinishedAt != nil && !t.FinishedAt.Before(now.Add(-FleetHistoryWindow))) {
			tk[t.ID] = true
		}
	}
	for _, w := range m.workloads {
		if controllerWorkload(w) {
			historyStrings(w, refs)
		}
	}
	// Active custody operations retain evidence through failed cleanup phases.
	for _, o := range m.llmCheckpointOps {
		if activeCheckpointHistory(o) {
			historyStrings(o, refs)
		}
	}
	for _, o := range m.llmDisplacementOps {
		if o.Phase != "completed" {
			historyStrings(o, refs)
		}
	}
	for _, a := range m.plannerActions {
		if a.FinishedAt == nil {
			historyStrings(a, refs)
		}
	}
	for _, c := range commands {
		if parent := m.nodeCommands[c.ReconcilesCommandID]; parent != nil && unsettledCommand(parent) {
			ck[c.ID] = true
		}
	}
	// Only unsettled rows contribute journal references. Do not expand links
	// from admin history, duration samples, or rows reached by these references.
	for _, c := range commands {
		if unsettledCommand(c) {
			historyStrings(c, refs)
		}
	}
	for _, t := range transitions {
		if protectedTransition(t) {
			historyStrings(t, refs)
		}
	}
	pass.preparedRows = len(commands) + len(transitions)
	for i := len(commands) - 1; i >= 0; i-- {
		c := commands[i]
		if !ck[c.ID] && !refs[c.ID] && !refs[c.IdempotencyKey] {
			pass.commands = append(pass.commands, c.ID)
		}
	}
	for i := len(transitions) - 1; i >= 0; i-- {
		t := transitions[i]
		if !tk[t.ID] && !refs[t.ID] && !refs[t.IdempotencyKey] {
			pass.transitions = append(pass.transitions, t.ID)
		}
	}
	return pass
}

func (m *MemoryStore) pruneControllerHistoryBatchLocked(now time.Time, batchSize int, pass *controllerHistoryPass) ControllerRetentionResult {
	var result ControllerRetentionResult
	batchSize = min(batchSize, controllerPruneBatchSize)
	for _, id := range pass.commands[:min(batchSize, len(pass.commands))] {
		pass.examinedCommands++
		c := m.nodeCommands[id]
		if c != nil && !unsettledCommand(c) && c.ExpiresAt.Before(now) {
			delete(m.nodeCommands, c.ID)
			delete(m.nodeCommandKeys, c.NodeID+"\x00"+c.IdempotencyKey)
			result.NodeCommands++
		}
	}
	pass.commands = pass.commands[min(batchSize, len(pass.commands)):]
	for _, id := range pass.transitions[:min(batchSize, len(pass.transitions))] {
		pass.examinedTransitions++
		t := m.transitions[id]
		if t != nil && !protectedTransition(t) && (t.FinishedAt == nil || t.FinishedAt.Before(now.Add(-FleetHistoryWindow))) {
			m.indexTraceLoadLocked(t, nil)
			delete(m.transitions, t.ID)
			delete(m.transitionKeys, t.IdempotencyKey)
			result.ResidencyTransitions++
		}
	}
	pass.transitions = pass.transitions[min(batchSize, len(pass.transitions)):]
	return result
}
