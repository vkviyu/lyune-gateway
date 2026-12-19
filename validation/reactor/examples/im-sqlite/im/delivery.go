package im

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"time"
)

// The gateway peer is the only network dependency of IM delivery. Individual
// client delivery remains asynchronous after Push returns.
type pusher interface {
	Push(context.Context, []uint64, []byte) error
}

func push(ctx context.Context, peer pusher, targets []uint64, event response) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	pushCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return peer.Push(pushCtx, targets, payload)
}

func (s *Service) sendTyping(ctx context.Context, peer pusher, user User, groupID uint64) error {
	targets, err := s.store.GroupTargets(ctx, user, groupID)
	if errors.Is(err, ErrNotMember) {
		return nil
	}
	if err != nil {
		return err
	}
	event := response{OK: true, Type: "typing", User: &user, GroupID: groupID}
	if err := push(ctx, peer, targets, event); err != nil {
		log.Printf("typing push dropped group_id=%d sender=%d: %v", groupID, user.ID, err)
	}
	return nil
}

func (s *Service) sendMessage(ctx context.Context, peer pusher, user User, request commandRequest) ([]byte, error) {
	text := strings.TrimSpace(request.Text)
	if text == "" || len(text) > 2000 {
		return commandFailure("message must contain 1-2000 bytes")
	}
	message, targets, err := s.store.SaveMessage(ctx, user, request.GroupID, text)
	if err != nil {
		return commandResult(response{}, err)
	}

	// The transaction has committed. A failed push is recoverable via history.
	event := response{OK: true, Type: "message", Message: &message}
	if err := push(ctx, peer, targets, event); err != nil {
		log.Printf("message push deferred to history group_id=%d message_id=%d: %v", message.GroupID, message.ID, err)
	}
	log.Printf("message stored group_id=%d message_id=%d sender=%d targets=%d", message.GroupID, message.ID, user.ID, len(targets))
	return commandResult(response{Type: "message_sent", Message: &message}, nil)
}
