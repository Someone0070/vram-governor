package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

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
	if prior, err := s.workloadStore.GetNodeCommandByIdempotency(ctx, command.NodeID, command.IdempotencyKey); err == nil && prior != nil {
		return s.workloadStore.CreateNodeCommand(ctx, command)
	} else if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, false, err
	}
	rows, err := s.workloadStore.ListNodeCommandRecovery(ctx, command.NodeID, "")
	if err != nil {
		return nil, false, err
	}
	for _, prior := range rows {
		if prior.Command == "load_model" && prior.Args["target_id"] == command.Args["target_id"] && (prior.Uncertain || prior.Status == domain.NodeCommandQueued || prior.Status == domain.NodeCommandSent) {
			return nil, false, fmt.Errorf("%w: router load %s awaits authoritative recovery", store.ErrNodeCommandConflict, prior.ID)
		}
	}
	return s.workloadStore.CreateNodeCommand(ctx, command)
}
