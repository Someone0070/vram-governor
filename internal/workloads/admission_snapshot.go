package workloads

import (
	"context"
	"reflect"
	"sync"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type workloadSnapshotKey struct{}

// workloadSnapshot belongs to one pass, never to the manager. Successful
// workload mutations update it so later candidates see this pass's admissions,
// cancellations and placement decisions without another full store listing.
type workloadSnapshot struct {
	mu                sync.Mutex
	rows              []*domain.Workload
	positions         map[string]int
	err               error
	queuedTargets     map[string]int
	runningPrincipals map[string]int
	queuedModels      map[string]int
	modelDemand       map[admissionModelKey]int
	routeDrains       map[admissionRouteKey]admissionDrainEstimate
	unresolvedModels  map[string]*domain.Workload
	models            map[string]string
	history           map[store.WorkloadHistoryFilter][]*domain.Workload
	historyErrors     map[store.WorkloadHistoryFilter]error
	eftMu             sync.Mutex
	eft               *admissionEFTSnapshot
}

type admissionModelKey struct {
	adapter string
	model   string
}

type admissionRouteKey struct {
	target string
	model  string
	slots  int
}

type admissionDrainEstimate struct {
	drain, spread float64
	ok            bool
}

func snapshotFromContext(ctx context.Context) *workloadSnapshot {
	snapshot, _ := ctx.Value(workloadSnapshotKey{}).(*workloadSnapshot)
	return snapshot
}

func newWorkloadSnapshot(rows []*domain.Workload, err error) *workloadSnapshot {
	snapshot := &workloadSnapshot{
		positions: make(map[string]int, len(rows)), err: err,
		queuedTargets: make(map[string]int), runningPrincipals: make(map[string]int),
		queuedModels: make(map[string]int), unresolvedModels: make(map[string]*domain.Workload),
		modelDemand: make(map[admissionModelKey]int),
		routeDrains: make(map[admissionRouteKey]admissionDrainEstimate),
		models:      make(map[string]string), history: make(map[store.WorkloadHistoryFilter][]*domain.Workload), historyErrors: make(map[store.WorkloadHistoryFilter]error),
	}
	for _, row := range rows {
		snapshot.update(row)
	}
	return snapshot
}

func (snapshot *workloadSnapshot) admissionRouteDrain(key admissionRouteKey) (admissionDrainEstimate, bool) {
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	estimate, ok := snapshot.routeDrains[key]
	return estimate, ok
}

func (snapshot *workloadSnapshot) cacheAdmissionRouteDrain(key admissionRouteKey, estimate admissionDrainEstimate) {
	snapshot.mu.Lock()
	snapshot.routeDrains[key] = estimate
	snapshot.mu.Unlock()
}

func (snapshot *workloadSnapshot) admissionModelDemand(adapter, model string) (int, bool) {
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	if snapshot.err != nil {
		return 0, false
	}
	return snapshot.modelDemand[admissionModelKey{adapter: adapter, model: model}], true
}

// withWorkloadSnapshot also bounds listings in standalone admission, eviction
// and watchdog operations. A failed listing is retained for the operation;
// demand checks must keep their conservative failure behavior.
func (m *Manager) withWorkloadSnapshot(ctx context.Context) context.Context {
	if snapshotFromContext(ctx) != nil {
		return ctx
	}
	rows, err := m.store.ListControllerWorkloads(ctx)
	return context.WithValue(ctx, workloadSnapshotKey{}, newWorkloadSnapshot(rows, err))
}

func (m *Manager) listWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	snapshot := snapshotFromContext(ctx)
	if snapshot == nil {
		return m.store.ListControllerWorkloads(ctx)
	}
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	// Callers may sort or mutate their rows before CAS. Keep those speculative
	// changes out of the snapshot until the store has accepted them.
	rows := make([]*domain.Workload, 0, len(snapshot.rows))
	for _, row := range snapshot.rows {
		rows = append(rows, copySnapshotWorkload(row))
	}
	return rows, snapshot.err
}

// copySnapshotWorkload isolates the mutable fields used by demand, sticky
// placement and estimates from projections that have not passed CAS yet.
func copySnapshotWorkload(row *domain.Workload) *domain.Workload {
	copy := *row
	copy.Request.Payload = append([]byte(nil), row.Request.Payload...)
	if row.Plan != nil {
		plan := *row.Plan
		copy.Plan = &plan
	}
	if row.Execution != nil {
		execution := *row.Execution
		copy.Execution = &execution
	}
	return &copy
}

func (m *Manager) updateWorkloadSnapshot(ctx context.Context, row *domain.Workload) {
	if snapshot := snapshotFromContext(ctx); snapshot != nil {
		snapshot.update(row)
	}
}

func queuedWorkload(row *domain.Workload) bool {
	return row.CancellationOwner == "" && (row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting)
}

func (snapshot *workloadSnapshot) index(row *domain.Workload, delta int) {
	if row.Status == domain.WorkloadRunning {
		snapshot.runningPrincipals[row.Request.PrincipalID] += delta
	}
	if !queuedWorkload(row) {
		return
	}
	snapshot.queuedTargets[row.Decision.TargetID] += delta
	if row.Plan != nil && row.Plan.TargetID != row.Decision.TargetID {
		snapshot.queuedTargets[row.Plan.TargetID] += delta
	}
	if model, resolved := snapshot.models[row.Request.ID]; resolved {
		snapshot.queuedModels[model] += delta
	} else if delta > 0 {
		snapshot.unresolvedModels[row.Request.ID] = row
	}
	if delta < 0 {
		delete(snapshot.unresolvedModels, row.Request.ID)
	}
}

func (snapshot *workloadSnapshot) update(row *domain.Workload) {
	if row == nil {
		return
	}
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	position, exists := snapshot.positions[row.Request.ID]
	if exists {
		old := snapshot.rows[position]
		snapshot.index(old, -1)
		snapshot.adjustModelDemand(old, -1)
		if !reflect.DeepEqual(old.Request, row.Request) {
			delete(snapshot.models, row.Request.ID)
		}
	} else {
		position = len(snapshot.rows)
		snapshot.positions[row.Request.ID] = position
		snapshot.rows = append(snapshot.rows, nil)
	}
	copy := copySnapshotWorkload(row)
	snapshot.rows[position] = copy
	snapshot.index(copy, 1)
	snapshot.adjustModelDemand(copy, 1)
}

func (snapshot *workloadSnapshot) adjustModelDemand(row *domain.Workload, delta int) {
	if row == nil || !(queuedWorkload(row) || row.Status == domain.WorkloadRunning && row.CancellationOwner == "") {
		return
	}
	model := workloadModel(row)
	if model == "" {
		return
	}
	key := admissionModelKey{adapter: row.Request.Adapter, model: model}
	snapshot.modelDemand[key] += delta
	if snapshot.modelDemand[key] <= 0 {
		delete(snapshot.modelDemand, key)
	}
}

func (snapshot *workloadSnapshot) principalActiveCount(principalID, excludeWorkloadID string) int {
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	if principalID == "" || snapshot.err != nil {
		return 0
	}
	count := snapshot.runningPrincipals[principalID]
	if position, exists := snapshot.positions[excludeWorkloadID]; exists {
		row := snapshot.rows[position]
		if row.Status == domain.WorkloadRunning && row.Request.PrincipalID == principalID {
			count--
		}
	}
	return count
}

// Resolve models lazily through the adapter, as modelHasQueuedDemand did.
// Request payloads and adapter requirements can disagree with Plan.Model;
// caching the adapter answer once per request preserves that distinction.
func (m *Manager) snapshotModelHasQueuedDemand(ctx context.Context, snapshot *workloadSnapshot, model string) bool {
	snapshot.mu.Lock()
	if snapshot.err != nil {
		snapshot.mu.Unlock()
		return true
	}
	unresolved := make([]*domain.Workload, 0, len(snapshot.unresolvedModels))
	for _, row := range snapshot.unresolvedModels {
		unresolved = append(unresolved, row)
	}
	snapshot.mu.Unlock()
	for _, row := range unresolved {
		m.mu.RLock()
		adapter := m.adapters[row.Request.Adapter]
		m.mu.RUnlock()
		resolvedModel := ""
		resolved := false
		if adapter != nil {
			requirements, err := adapter.Requirements(ctx, row.Request)
			resolvedModel, resolved = requirements.Model, err == nil
		}
		snapshot.mu.Lock()
		if resolved && snapshot.unresolvedModels[row.Request.ID] == row {
			delete(snapshot.unresolvedModels, row.Request.ID)
			snapshot.models[row.Request.ID] = resolvedModel
			snapshot.queuedModels[resolvedModel]++
		}
		// Failed requirements never counted as demand, including an empty
		// model. Leave them unresolved so later checks can retry.
		snapshot.mu.Unlock()
	}
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	return snapshot.queuedModels[model] > 0
}

// modelHasQueuedDemandAtLeast is modelHasQueuedDemand counting only queued
// work ranked at least priority. Lower-ranked queued work must not protect a
// resident model from a higher-ranked request: the higher one already holds
// the GPU for itself (pass waiter), so the lower one cannot run either, and
// the rig stalled - Gemma 31B loaded with one queued request, the 27B ranked
// above it waiting for its GPUs, neither able to move.
func (m *Manager) modelHasQueuedDemandAtLeast(ctx context.Context, model string, priority int) bool {
	if !m.modelHasQueuedDemand(ctx, model) {
		return false
	}
	var rows []*domain.Workload
	if snapshot := snapshotFromContext(ctx); snapshot != nil {
		snapshot.mu.Lock()
		if snapshot.err != nil {
			snapshot.mu.Unlock()
			return true
		}
		rows = append(rows, snapshot.rows...)
		snapshot.mu.Unlock()
	} else {
		listed, err := m.listWorkloads(ctx)
		if err != nil {
			return true
		}
		rows = listed
	}
	for _, row := range rows {
		if !queuedWorkload(row) {
			continue
		}
		if effectiveWorkloadPriority(row) < priority {
			continue
		}
		m.mu.RLock()
		adapter := m.adapters[row.Request.Adapter]
		m.mu.RUnlock()
		if adapter == nil {
			continue
		}
		if requirements, err := adapter.Requirements(ctx, row.Request); err == nil && requirements.Model == model {
			return true
		}
	}
	return false
}

// Each distinct history predicate is read once per pass. History rows never
// widen the active-demand inventory or reintroduce terminal payload scans.
func (m *Manager) workloadHistory(ctx context.Context, filter store.WorkloadHistoryFilter) ([]*domain.Workload, error) {
	snapshot := snapshotFromContext(ctx)
	if snapshot == nil {
		return m.store.ListWorkloadHistory(ctx, filter)
	}
	snapshot.mu.Lock()
	defer snapshot.mu.Unlock()
	if _, found := snapshot.history[filter]; !found {
		rows, err := m.store.ListWorkloadHistory(ctx, filter)
		snapshot.history[filter], snapshot.historyErrors[filter] = rows, err
	}
	return snapshot.history[filter], snapshot.historyErrors[filter]
}
