package im

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

type offlinePeer struct {
	targets []uint64
	events  []response
}

func (p *offlinePeer) Push(ctx context.Context, targets []uint64, payload []byte) error {
	var event response
	if err := json.Unmarshal(payload, &event); err != nil {
		return err
	}
	p.targets = targets
	p.events = append(p.events, event)
	return errors.New("peer offline")
}

func TestHistorySurvivesPushFailureAndTypingIsTransient(t *testing.T) {
	store, err := OpenStore(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := t.Context()
	service := NewService(store, 0, time.Minute)
	register := func(name string) User {
		t.Helper()
		user, err := store.Register(ctx, name, name, make([]byte, 32), make([]byte, 16))
		if err != nil {
			t.Fatal(err)
		}
		return user
	}
	alice, bob := register("alice"), register("bob")
	group, err := store.CreateGroup(ctx, alice, "Delivery", "invite")
	if err != nil {
		t.Fatal(err)
	}
	peer := new(offlinePeer)
	command := commandRequest{Type: "send_message", GroupID: group.ID, Text: "  persisted  "}
	denied, err := service.execute(ctx, peer, bob, command)
	var result response
	if err != nil || json.Unmarshal(denied, &result) != nil || result.OK || result.Type != "error" || len(peer.events) != 0 {
		t.Fatalf("non-member send: %s %v", denied, err)
	}
	if _, err := store.JoinGroup(ctx, bob, group.InviteCode); err != nil {
		t.Fatal(err)
	}
	sent, err := service.execute(ctx, peer, alice, command)
	if err != nil || json.Unmarshal(sent, &result) != nil || !result.OK || result.Type != "message_sent" || result.Message == nil {
		t.Fatalf("send: %s %v", sent, err)
	}
	if len(peer.targets) != 2 || peer.targets[0] != alice.ID || peer.targets[1] != bob.ID || len(peer.events) != 1 || peer.events[0].Type != "message" {
		t.Fatalf("delivery: %+v", peer)
	}
	if _, err := service.execute(ctx, peer, bob, commandRequest{Type: "typing", GroupID: group.ID}); err != nil {
		t.Fatal(err)
	}
	if len(peer.events) != 2 || peer.events[1].Type != "typing" {
		t.Fatalf("typing: %+v", peer.events)
	}
	history, err := store.History(ctx, bob, group.ID, 100)
	if err != nil || len(history) != 1 || history[0].ID != result.Message.ID || history[0].Text != "persisted" {
		t.Fatalf("history: %+v %v", history, err)
	}
}
