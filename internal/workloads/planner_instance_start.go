package workloads

import (
	"fmt"
	"vram-governor/internal/domain"
)

// The agent routersFree preflight requires empty routers. A planner cannot
// promise start-first safety by secretly unloading those routers in Phase 2.
// Reject before publishing instance holds, which themselves fence admission.
func (m *Manager) plannerInstanceStartReady(s domain.InstanceSpec) error {
	for _, t := range m.Targets() {
		if t.NodeID != s.NodeID || !cardsOverlap(s.Cards, targetAccelerators(t)) {
			continue
		}
		if len(t.ResidentModels) > 0 && !(runtimeClass(t.Adapter) != "" && m.runtimePaused(t.ID)) {
			return fmt.Errorf("start_instance not issued: target %s still holds destination cards %v with models %v; cannot start before draining source", t.ID, s.Cards, t.ResidentModels)
		}
	}
	if m.instanceCardsBusy(s) {
		return fmt.Errorf("start_instance not issued: destination cards %v have active placement reservations", s.Cards)
	}
	return nil
}
