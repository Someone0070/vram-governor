package api

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

var gpuReservationID = regexp.MustCompile(`-gpu([0-9]+)$`)

// cardReservationsForNode returns the node-local stable IDs used by the
// calibration scripts. Unreserved cards are included so every push replaces
// the prior snapshot and clears reservations that were removed.
func cardReservationsForNode(nodeID string, nodes []*domain.Node, reservations []*store.AcceleratorReservation) (wsproto.CardReservationsPayload, []string) {
	payload := wsproto.CardReservationsPayload{Cards: make(map[string]string)}
	for _, node := range nodes {
		if node == nil || node.ID != nodeID {
			continue
		}
		for _, accelerator := range node.Accelerators {
			if match := gpuReservationID.FindStringSubmatch(accelerator.ID); len(match) == 2 {
				payload.Cards["gpu"+match[1]] = "none"
			}
		}
	}
	for _, row := range reservations {
		if row == nil || !strings.HasPrefix(row.AcceleratorID, nodeID+"-") {
			continue
		}
		if match := gpuReservationID.FindStringSubmatch(row.AcceleratorID); len(match) == 2 {
			payload.Cards["gpu"+match[1]] = strings.ToLower(strings.TrimSpace(row.ReservedFor))
		}
	}
	var reserved []string
	for card, owner := range payload.Cards {
		if owner != "" && owner != "none" && owner != "llm" {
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
	return s.sendAckWithCardReservations(ctx, connection, true, "", payload.Cards, reservedCardsFromPayload(payload.Cards))
}

func reservedCardsFromPayload(cards map[string]string) []string {
	var reserved []string
	for card, owner := range cards {
		owner = strings.ToLower(strings.TrimSpace(owner))
		if owner != "" && owner != "none" && owner != "llm" {
			reserved = append(reserved, card)
		}
	}
	sort.Strings(reserved)
	return reserved
}

func (s *Server) cardReservationsSnapshot(ctx context.Context, nodeID string) (wsproto.CardReservationsPayload, error) {
	backend, ok := s.workloadStore.(store.AcceleratorReservationStore)
	if !ok {
		return wsproto.CardReservationsPayload{}, nil
	}
	reservations, err := backend.ListAcceleratorReservations(ctx)
	if err != nil {
		return wsproto.CardReservationsPayload{}, fmt.Errorf("list accelerator reservations: %w", err)
	}
	nodes, err := s.nodes.ListNodes(ctx)
	if err != nil {
		return wsproto.CardReservationsPayload{}, fmt.Errorf("list nodes for accelerator reservations: %w", err)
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
	backend, ok := s.workloadStore.(store.AcceleratorReservationStore)
	if !ok {
		return nil, 0, false
	}
	reservations, err := backend.ListAcceleratorReservations(ctx)
	if err != nil {
		return nil, 0, false
	}
	nodes, err := s.nodes.ListNodes(ctx)
	if err != nil {
		return nil, 0, false
	}
	payload, reserved := cardReservationsForNode(nodeID, nodes, reservations)
	if payload.Cards == nil {
		return reserved, 0, true
	}
	return reserved, len(payload.Cards), true
}
