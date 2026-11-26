package api

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

var gpuReservationID = regexp.MustCompile(`-gpu([0-9]+)$`)

// Every node message and each node's 1 s watcher listed all nodes (with
// their large telemetry snapshots) and all reservations: ~9% of controller
// CPU (2026-11-22). The inputs are shared for reservationInputsTTL; an edit
// still reaches nodes within ~3 s.
const reservationInputsTTL = 2 * time.Second

type reservationInputs struct {
	mu           sync.Mutex
	at           time.Time
	nodes        []*domain.Node
	reservations []*store.AcceleratorReservation
}

func (s *Server) cardReservationInputs(ctx context.Context) ([]*domain.Node, []*store.AcceleratorReservation, error) {
	backend, ok := s.workloadStore.(store.AcceleratorReservationStore)
	if !ok {
		return nil, nil, errNoReservationStore
	}
	c := &s.reservationCache
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.at.IsZero() && time.Since(c.at) < reservationInputsTTL {
		return c.nodes, c.reservations, nil
	}
	reservations, err := backend.ListAcceleratorReservations(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("list accelerator reservations: %w", err)
	}
	nodes, err := s.nodes.ListNodes(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("list nodes for accelerator reservations: %w", err)
	}
	c.at, c.nodes, c.reservations = time.Now(), nodes, reservations
	return nodes, reservations, nil
}

var errNoReservationStore = fmt.Errorf("no accelerator reservation store")

// invalidateCardReservationInputs makes the next push re-read reservations;
// every reservation write calls it so edits are not delayed by the cache.
func (s *Server) invalidateCardReservationInputs() {
	s.reservationCache.mu.Lock()
	s.reservationCache.at = time.Time{}
	s.reservationCache.mu.Unlock()
}

// cardReservationsForNode returns the node-local stable IDs used by the
// calibration scripts. Unreserved cards are included so every push replaces
// the prior snapshot and clears reservations that were removed.
func cardReservationsForNode(nodeID string, nodes []*domain.Node, reservations []*store.AcceleratorReservation) (wsproto.CardReservationsPayload, []string) {
	payload := wsproto.CardReservationsPayload{Cards: make(map[string]string), Uses: make(map[string][]string)}
	for _, node := range nodes {
		if node == nil || node.ID != nodeID {
			continue
		}
		for _, accelerator := range node.Accelerators {
			if match := gpuReservationID.FindStringSubmatch(accelerator.ID); len(match) == 2 {
				payload.Cards["gpu"+match[1]] = "none"
				payload.Uses["gpu"+match[1]] = []string{}
			}
		}
	}
	for _, row := range reservations {
		if row == nil || !strings.HasPrefix(row.AcceleratorID, nodeID+"-") {
			continue
		}
		if match := gpuReservationID.FindStringSubmatch(row.AcceleratorID); len(match) == 2 {
			card := "gpu" + match[1]
			payload.Cards[card] = strings.ToLower(strings.TrimSpace(row.ReservedFor))
			uses := append([]string{}, row.Uses...)
			if row.Uses == nil {
				switch strings.ToLower(strings.TrimSpace(row.ReservedFor)) {
				case "comfy", "llm", "mining":
					uses = []string{strings.ToLower(strings.TrimSpace(row.ReservedFor))}
				default:
					uses = []string{}
				}
			}
			payload.Uses[card] = uses
		}
	}
	var reserved []string
	for card, uses := range payload.Uses {
		if len(uses) > 0 && !containsReservationUse(uses, "llm") {
			reserved = append(reserved, card)
		}
	}
	sort.Strings(reserved)
	return payload, reserved
}

func (s *Server) pushCardReservations(ctx context.Context, nodeID string, connection *nodeConnection) error {
	payload, err := s.cardReservationsSnapshot(ctx, nodeID)
	if err != nil {
		return err
	}
	return s.sendAckWithCardReservations(ctx, connection, true, "", payload.Cards, payload.Uses, reservedCardsFromUses(payload.Uses))
}

func containsReservationUse(uses []string, use string) bool {
	for _, candidate := range uses {
		if candidate == use {
			return true
		}
	}
	return false
}

func reservedCardsFromUses(uses map[string][]string) []string {
	var reserved []string
	for card, cardUses := range uses {
		if len(cardUses) > 0 && !containsReservationUse(cardUses, "llm") {
			reserved = append(reserved, card)
		}
	}
	sort.Strings(reserved)
	return reserved
}

func (s *Server) cardReservationsSnapshot(ctx context.Context, nodeID string) (wsproto.CardReservationsPayload, error) {
	nodes, reservations, err := s.cardReservationInputs(ctx)
	if err == errNoReservationStore {
		return wsproto.CardReservationsPayload{}, nil
	}
	if err != nil {
		return wsproto.CardReservationsPayload{}, err
	}
	payload, _ := cardReservationsForNode(nodeID, nodes, reservations)
	return payload, nil
}

// watchCardReservations makes controller-side reservation edits visible to
// an already connected node. The admin write path stays narrow and the
// periodic snapshot is idempotent; changes are sent as soon as observed.
func (s *Server) watchCardReservations(ctx context.Context, nodeID string, connection *nodeConnection) {
	payload, err := s.cardReservationsSnapshot(ctx, nodeID)
	if err != nil {
		s.log.Warn("could not read card reservations", "node_id", nodeID, "error", err)
	}
	last, _ := json.Marshal(payload)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			current, readErr := s.cardReservationsSnapshot(ctx, nodeID)
			if readErr != nil {
				s.log.Warn("could not refresh card reservations", "node_id", nodeID, "error", readErr)
				continue
			}
			body, _ := json.Marshal(current)
			if string(body) == string(last) {
				continue
			}
			if err := s.pushCardReservations(ctx, nodeID, connection); err != nil {
				if !s.isCurrentNodeConnection(nodeID, connection) {
					return
				}
				s.log.Warn("could not push changed card reservations", "node_id", nodeID, "error", err)
				continue
			}
			last = body
		}
	}
}

func (s *Server) reservedCardsForNode(ctx context.Context, nodeID string) ([]string, int, bool) {
	nodes, reservations, err := s.cardReservationInputs(ctx)
	if err != nil {
		return nil, 0, false
	}
	payload, reserved := cardReservationsForNode(nodeID, nodes, reservations)
	if payload.Cards == nil {
		return reserved, 0, true
	}
	return reservedCardsFromUses(payload.Uses), len(payload.Cards), true
}
