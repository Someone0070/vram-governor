package api

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

func TestCardReservationsPushOnConnectAndChange(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	_, err := backing.UpsertNode(ctx, &domain.Node{ID: "node", Accelerators: []domain.Accelerator{{ID: "node-gpu4"}, {ID: "node-gpu14"}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = backing.PutAcceleratorReservation(ctx, &store.AcceleratorReservation{AcceleratorID: "node-gpu4", ReservedFor: "mining", SetBy: "admin"}, "reserve-4")
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{nodes: backing, workloadStore: backing, nodeConnections: make(map[string]*nodeConnection)}
	var received []wsproto.Envelope
	connection := &nodeConnection{nodeID: "node", generation: 1, writeHook: func(_ context.Context, envelope wsproto.Envelope) error {
		received = append(received, envelope)
		return nil
	}}
	server.nodeConnections["node"] = connection
	if err := server.pushCardReservations(ctx, "node", connection); err != nil { // connect snapshot
		t.Fatal(err)
	}
	_, err = backing.PutAcceleratorReservation(ctx, &store.AcceleratorReservation{AcceleratorID: "node-gpu14", Uses: []string{"mining", "comfy"}, SetBy: "admin", SetAt: time.Now()}, "reserve-14")
	if err != nil {
		t.Fatal(err)
	}
	server.invalidateCardReservationInputs()                                     // what the admin write path does
	if err := server.pushCardReservations(ctx, "node", connection); err != nil { // reservation update
		t.Fatal(err)
	}
	if len(received) != 2 || received[0].Type != wsproto.MsgAck || received[1].Type != wsproto.MsgAck {
		t.Fatalf("reservation snapshots = %#v", received)
	}
	var initialAck wsproto.AckPayload
	if err := json.Unmarshal(received[0].Payload, &initialAck); err != nil {
		t.Fatal(err)
	}
	if initialAck.CardReservations["gpu14"] != "none" || initialAck.Uses["gpu14"] == nil || len(initialAck.Uses["gpu14"]) != 0 {
		t.Fatalf("empty reservation was not pushed as an empty uses array: %+v", initialAck)
	}
	var payload wsproto.CardReservationsPayload
	var changeAck wsproto.AckPayload
	if err := json.Unmarshal(received[1].Payload, &changeAck); err != nil {
		t.Fatal(err)
	}
	payload.Cards = changeAck.CardReservations
	payload.Uses = changeAck.Uses
	if payload.Cards["gpu4"] != "mining" || payload.Cards["gpu14"] != "comfy" {
		t.Fatalf("pushed reservation map = %#v", payload.Cards)
	}
	if len(payload.Uses["gpu14"]) != 2 || payload.Uses["gpu14"][0] != "comfy" || payload.Uses["gpu14"][1] != "mining" {
		t.Fatalf("pushed uses map = %#v", payload.Uses)
	}
	reserved, total, known := server.reservedCardsForNode(ctx, "node")
	if !known {
		t.Fatal("reservation snapshot should be available")
	}
	if total != 2 {
		t.Fatalf("node card count = %d", total)
	}
	if len(reserved) != 2 || reserved[0] != "gpu14" || reserved[1] != "gpu4" {
		t.Fatalf("reserved cards in calibration ack = %#v", reserved)
	}
	if err := server.sendAck(ctx, connection, true, "calibration:token", reserved); err != nil {
		t.Fatal(err)
	}
	var ack wsproto.AckPayload
	if err := json.Unmarshal(received[len(received)-1].Payload, &ack); err != nil {
		t.Fatal(err)
	}
	if ack.Message != "calibration:token" || len(ack.ReservedCards) != 2 || ack.ReservedCards[0] != "gpu14" || ack.ReservedCards[1] != "gpu4" || ack.CardReservations["gpu4"] != "mining" {
		t.Fatalf("calibration ack did not carry reserved cards: %+v", ack)
	}
}
