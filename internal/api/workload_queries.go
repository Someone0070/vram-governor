package api

import (
	"net/http"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func ownerWorkloadFilter(p Principal) store.WorkloadSummaryFilter {
	f := store.WorkloadSummaryFilter{}
	if !hasScope(p, "admin") {
		f.OwnerID = p.OwnerID
		f.OwnerScoped = true
	}
	return f
}
func activeWorkloadStatuses() []domain.WorkloadStatus {
	return []domain.WorkloadStatus{domain.WorkloadQueued, domain.WorkloadWaiting, domain.WorkloadRunning}
}
func (s *Server) comfyQueueSummaries(r *http.Request, p Principal) ([]*domain.Workload, error) {
	f := ownerWorkloadFilter(p)
	f.Plane = domain.PlaneComfy
	f.Statuses = activeWorkloadStatuses()
	return s.workloads.QuerySummaries(r.Context(), f)
}

func activeListWorkload(s domain.WorkloadStatus) bool {
	return s != domain.WorkloadSucceeded && s != domain.WorkloadFailed && s != domain.WorkloadCancelled && s != domain.WorkloadRejected
}
