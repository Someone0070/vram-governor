package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/workloads"
)

func (s *Server) handleProgress(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	if s.workloads == nil {
		writeJSON(w, 503, map[string]string{"error": "progress unavailable"})
		return
	}
	writeJSON(w, 200, s.workloads.ProgressStatus())
}

// Each stale command is inspected through R9, including sent commands whose
// result never arrived. Queries and advertisements run independently so one
// silent command cannot prevent inspection of the rest of the node.
func (s *Server) recoverProgressNode(ctx context.Context, node string, bound time.Duration) error {
	rows, err := s.workloadStore.ListNodeCommandRecovery(ctx, node, "")
	if err != nil {
		return err
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures []string
	record := func(err error) {
		if err != nil {
			mu.Lock()
			failures = append(failures, err.Error())
			mu.Unlock()
		}
	}
	for _, row := range rows {
		if row.Command == "command_status" {
			continue
		}
		if !row.Uncertain && row.Status != domain.NodeCommandSent && row.Status != domain.NodeCommandQueued {
			continue
		}
		limit := s.measuredNodeCommandDuration(ctx, row)
		if limit <= 0 {
			limit = bound
		} // no command measurement: model progress envelope
		at := row.CreatedAt
		if row.SentAt != nil {
			at = *row.SentAt
		}
		if time.Since(at) < limit {
			continue
		}
		wg.Add(1)
		go func(command *domain.NodeCommand) {
			defer wg.Done()
			if residencyMutation(command.Command) {
				_, settled, err := s.recoverCommandLedger(ctx, command)
				record(err)
				if !settled && err == nil {
					_, err = s.reconcileUncertainNodeCommand(ctx, command)
					record(err)
				}
			} else {
				// R9 ledger has an exact signed original envelope for every command type.
				_, _, err := s.recoverCommandLedger(ctx, command)
				record(err)
			}
		}(row)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := s.executeNodeCommand(ctx, node, "refresh_capabilities", map[string]any{}, "progress-refresh:"+node+":"+newCommandID())
		record(err)
	}()
	wg.Wait()
	if len(failures) > 0 {
		return fmt.Errorf("progress node refresh: %s", strings.Join(failures, "; "))
	}
	return nil
}
func (s *Server) configureProgress() {
	webhook := s.cfg.Alerts.WebhookURL
	if value := os.Getenv("VG_ALERT_WEBHOOK"); value != "" {
		webhook = value
	}
	s.workloads.ConfigureProgress(webhook, s.recoverProgressNode, nil)
}

// Optional per-process/card telemetry extension. Older agents report only card
// totals; those totals cannot prove that an advertised speech/Comfy model owns
// VRAM. Model availability remains separate from physical residency.
func (s *Server) observeProgressRuntimeVRAM(node string, raw json.RawMessage) {
	if s.workloads == nil {
		return
	}
	var envelope struct {
		Processes []workloads.RuntimeVRAMObservation `json:"processes"`
	}
	if json.Unmarshal(raw, &envelope) == nil {
		s.workloads.ObserveRuntimeVRAM(node, envelope.Processes)
	}
}
