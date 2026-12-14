package store

import (
	"context"
	"sort"
	"time"
)

// PlannerScoreStore recovers pending scores by keyset without decoding plans or
// retaining the decision journal. A sweep resumes on the next admission cadence.
type PlannerScoreStore interface {
	ListPlannerScorePage(context.Context, time.Time, string, int) ([]PlannerDecision, error)
}

func (p *PostgresWorkloadStore) ListPlannerScorePage(ctx context.Context, after time.Time, id string, limit int) ([]PlannerDecision, error) {
	return p.plannerRows(ctx, "SELECT jsonb_build_object('id',id,'at',at,'job_ids',body->'job_ids','keep_makespan',keep_makespan,'predicted_makespan',predicted_makespan) FROM planner_decisions WHERE actual_finished_at IS NULL AND (at,id)>($1,$2) ORDER BY at,id LIMIT $3", after, id, limit)
}
func (m *MemoryStore) ListPlannerScorePage(ctx context.Context, after time.Time, id string, limit int) ([]PlannerDecision, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var rows []PlannerDecision
	for _, d := range m.plannerDecisions {
		if d.ActualFinishedAt == nil && (d.At.After(after) || (d.At.Equal(after) && d.ID > id)) {
			rows = append(rows, PlannerDecision{ID: d.ID, At: d.At, JobIDs: d.JobIDs, KeepMakespan: d.KeepMakespan, PredictedMakespan: d.PredictedMakespan})
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].At.Equal(rows[j].At) {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].At.Before(rows[j].At)
	})
	rows = rows[:min(max(0, limit), len(rows))]
	for i := range rows {
		rows[i].JobIDs = append([]string(nil), rows[i].JobIDs...)
	}
	return rows, nil
}
