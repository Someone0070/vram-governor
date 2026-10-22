package store

import (
	"context"
	"fmt"
	"strings"

	"vram-governor/internal/domain"
)

func targetTransitionWindow(rows []*domain.ResidencyTransition) map[string]bool {
	return selectTransitionWindow(rows, false)
}

func (m *MemoryStore) ResidencyTargetGenerations(ctx context.Context, targetID, fingerprint string) (uint64, uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var exact, anyGeneration uint64
	for _, r := range m.transitions {
		if r.TargetID == targetID {
			anyGeneration = max(anyGeneration, r.TargetGeneration)
			if r.ExecutionFingerprint == fingerprint {
				exact = max(exact, r.TargetGeneration)
			}
		}
	}
	return exact, anyGeneration, nil
}
func (p *PostgresWorkloadStore) ResidencyTargetGenerations(ctx context.Context, targetID, fingerprint string) (uint64, uint64, error) {
	// Separate MAX seeks use the expression indexes; no command/transition body
	// crosses the database boundary for target registration.
	var exact, anyGeneration uint64
	err := p.db.QueryRowContext(ctx, `SELECT
 COALESCE((SELECT MAX(COALESCE((body->>'target_generation')::bigint,0)) FROM residency_transitions WHERE target_id=$1 AND COALESCE(body->>'execution_fingerprint','')=$2),0),
 COALESCE((SELECT MAX(COALESCE((body->>'target_generation')::bigint,0)) FROM residency_transitions WHERE target_id=$1),0)`, targetID, fingerprint).Scan(&exact, &anyGeneration)
	return exact, anyGeneration, err
}

// Each lateral branch is an index seek with its own reader-sized LIMIT.
// Like retention's pass preparation, hot-path reads never rank the
// complete historical JSON journal before finding their few evidence rows.
func targetTransitionWindowSQL(where string) string {
	tiers := []domain.ResidencyTier{domain.ResidencyRemote, domain.ResidencyColdDisk, domain.ResidencyWarmRAM, domain.ResidencyHotVRAM}
	values := make([]string, 0, len(tiers))
	for _, tier := range tiers {
		values = append(values, "('"+string(tier)+"')")
	}
	return `WITH pairs AS (SELECT DISTINCT target_id,model FROM residency_transitions ` + where + `)
 SELECT selected.id FROM pairs p CROSS JOIN LATERAL (
 SELECT id FROM residency_transitions WHERE target_id=p.target_id AND model=p.model AND ` + protectedTransitionSQL + `
 UNION SELECT id FROM (SELECT id FROM residency_transitions WHERE target_id=p.target_id AND model=p.model ORDER BY created_at DESC,id DESC LIMIT 2) recent
 UNION SELECT id FROM (SELECT id FROM residency_transitions WHERE target_id=p.target_id AND model=p.model AND finished_at IS NOT NULL ORDER BY finished_at DESC,created_at DESC,id DESC LIMIT 1) completion
 UNION SELECT samples.id FROM (VALUES ` + strings.Join(values, ",") + `) AS f(tier) CROSS JOIN (VALUES ` + strings.Join(values, ",") + `) AS t(tier)
 CROSS JOIN LATERAL (
 SELECT id FROM residency_transitions WHERE target_id=p.target_id AND model=p.model AND status='succeeded'
 AND body->>'from_tier'=f.tier AND body->>'to_tier'=t.tier AND body->>'started_at' IS NOT NULL AND finished_at IS NOT NULL
 ORDER BY created_at DESC,id DESC LIMIT ` + fmt.Sprint(DurationEvidenceSamples) + `
 ) samples
 ) selected`
}

func (m *MemoryStore) GetNodeCommandByIdempotency(ctx context.Context, nodeID, key string) (*domain.NodeCommand, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	c := m.nodeCommands[m.nodeCommandKeys[nodeID+"\x00"+key]]
	if c == nil {
		return nil, ErrNotFound
	}
	return cloneNodeCommand(c), nil
}
func (p *PostgresWorkloadStore) GetNodeCommandByIdempotency(ctx context.Context, nodeID, key string) (*domain.NodeCommand, error) {
	rows, err := p.listFilteredCommands(ctx, `SELECT body FROM node_commands WHERE node_id=$1 AND idempotency_key=$2`, nodeID, key)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	return rows[0], nil
}
