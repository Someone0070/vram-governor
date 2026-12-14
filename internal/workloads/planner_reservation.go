package workloads

import "strings"

// Callers hold placementMu. Planner lifecycle reservations are exclusive even
// on pooled routes; a capacity slot is not permission to unload a running copy.
func (m *Manager) plannerReservationConflictLocked(t Target, id string) bool {
	exclusive := strings.HasPrefix(id, "planner-command:")
	for _, p := range m.activePlacements {
		if p.workloadID == id {
			continue
		}
		if p.targetID != t.ID && !containsString(targetAccelerators(t), p.acceleratorID) {
			continue
		}
		if exclusive || strings.HasPrefix(p.workloadID, "planner-command:") {
			return true
		}
	}
	return false
}
