package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

var routerCommandGuard sync.Mutex

func canonicalReadKey(key, node, command string, args map[string]any) string {
	body, _ := json.Marshal(struct {
		Node, Command string
		Args          map[string]any
	}{node, command, args})
	sum := sha256.Sum256(body)
	return key + ":args-" + hex.EncodeToString(sum[:])
}

// A durable queued/sent/uncertain load owns its router across controller
// restarts. Check and creation are atomic within the controller; recovery reads
// never acquire this claim and remain free to settle its owner.
func (s *Server) createRouterCommand(ctx context.Context, command *domain.NodeCommand) (*domain.NodeCommand, bool, error) {
	if command.Command != "load_model" {
		return s.workloadStore.CreateNodeCommand(ctx, command)
	}
	routerCommandGuard.Lock()
	defer routerCommandGuard.Unlock()
	// Release the global admission guard while waiting for the node. Re-scan
	// under the guard afterwards so a competing creator cannot slip a second
	// load between recovery and creation, or stall unrelated routers on I/O.
	attempted := make(map[string]error)
	for {
		if prior, err := s.workloadStore.GetNodeCommandByIdempotency(ctx, command.NodeID, command.IdempotencyKey); err == nil && prior != nil {
			return s.workloadStore.CreateNodeCommand(ctx, command)
		} else if err != nil && !errors.Is(err, store.ErrNotFound) {
			return nil, false, err
		}
		rows, err := s.workloadStore.ListNodeCommandRecovery(ctx, command.NodeID, "")
		if err != nil {
			return nil, false, err
		}
		var blocker *domain.NodeCommand
		for _, prior := range rows {
			if prior.Command == "load_model" && prior.Args["target_id"] == command.Args["target_id"] && (prior.Uncertain || prior.Status == domain.NodeCommandQueued || prior.Status == domain.NodeCommandSent) {
				blocker = prior
				break
			}
		}
		if blocker == nil {
			return s.workloadStore.CreateNodeCommand(ctx, command)
		}
		if recoveryErr, tried := attempted[blocker.ID]; tried {
			return nil, false, fmt.Errorf("%w: router load %s awaits authoritative recovery (age=%s status=%s uncertain=%t error=%q recovery=%v)", store.ErrNodeCommandConflict, blocker.ID, time.Since(blocker.CreatedAt), blocker.Status, blocker.Uncertain, blocker.Error, recoveryErr)
		}
		routerCommandGuard.Unlock()
		recoveryErr := s.recoverUnsettledNodeCommand(ctx, blocker)
		routerCommandGuard.Lock()
		attempted[blocker.ID] = recoveryErr
	}
}

// recoverUnsettledNodeCommand is shared by admission and registration recovery. Age
// permits inspection, never a guessed terminal outcome. A disconnected node
// retains its durable owner until a signed ledger/runtime read can complete.
func (s *Server) recoverUnsettledNodeCommand(ctx context.Context, command *domain.NodeCommand) error {
	if command.Command == "load_model" && !s.nodeCommandOverdue(ctx, command) {
		return nil
	}
	s.nodeConnMu.RLock()
	connection := s.nodeConnections[command.NodeID]
	s.nodeConnMu.RUnlock()
	if !s.isCurrentNodeConnection(command.NodeID, connection) {
		return fmt.Errorf("unresolved: node is offline")
	}
	ctx, cancel := context.WithTimeout(ctx, s.nodeRecoveryWindow(ctx, command))
	defer cancel()
	current := command
	var err error
	if residencyMutation(command.Command) {
		current, err = s.promoteResidencyCommand(ctx, command)
		if err != nil {
			return err
		}
	} else {
		_, settled, ledgerErr := s.recoverCommandLedger(ctx, current)
		if settled || ledgerErr != nil {
			return ledgerErr
		}
	}
	if current.Uncertain {
		_, err = s.reconcileUncertainNodeCommand(ctx, current)
		if latest, getErr := s.workloadStore.GetNodeCommand(ctx, current.ID); getErr == nil && latest.Uncertain {
			s.scheduleNodeRecovery(latest.ID)
		}
	}
	return err
}

// Reuse the configured/signed command window for the bounded recovery pass.
// A missing historical window falls back to the existing recovery cadence.
func (s *Server) nodeRecoveryWindow(ctx context.Context, command *domain.NodeCommand) time.Duration {
	window := s.nodeCommandExpiry
	if window <= 0 {
		window = command.ExpiresAt.Sub(command.CreatedAt)
	}
	return max(window, s.nodeRecoveryDelay(ctx, command))
}
