package im

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/vkviyu/lyune-gateway/validation/reactor"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

type commandRequest struct {
	Type       string `json:"type"`
	Token      string `json:"token"`
	Name       string `json:"name,omitempty"`
	InviteCode string `json:"invite_code,omitempty"`
	GroupID    uint64 `json:"group_id,omitempty"`
	Text       string `json:"text,omitempty"`
}

type response struct {
	OK        bool       `json:"ok"`
	Type      string     `json:"type"`
	Error     string     `json:"error,omitempty"`
	Token     string     `json:"token,omitempty"`
	ExpiresAt string     `json:"expires_at,omitempty"`
	User      *User      `json:"user,omitempty"`
	Group     *Group     `json:"group,omitempty"`
	Groups    []Group    `json:"groups,omitempty"`
	Message   *Message   `json:"message,omitempty"`
	Messages  []Message  `json:"messages,omitempty"`
	Presence  []Presence `json:"presence,omitempty"`
	GroupID   uint64     `json:"group_id,omitempty"`
}

func (s *Service) handleCommand(ctx context.Context, call reactor.Request) ([]byte, error) {
	var request commandRequest
	if err := json.Unmarshal(call.Body, &request); err != nil {
		return commandFailure("invalid command JSON")
	}
	if request.Type == "typing" {
		if call.Response != protocol.ResponseNone {
			return commandFailure("typing must use a no-response exchange")
		}
	} else if call.Response != protocol.ResponseRequired {
		return commandFailure("this command requires an application response")
	}
	user, err := s.authenticateCommand(ctx, request.Token)
	if err != nil {
		return commandFailure("session is invalid or expired")
	}

	return s.execute(ctx, call.Peer, user, request)
}

func (s *Service) execute(ctx context.Context, peer pusher, user User, request commandRequest) ([]byte, error) {
	switch request.Type {
	case "typing":
		return nil, s.sendTyping(ctx, peer, user, request.GroupID)
	case "send_message":
		return s.sendMessage(ctx, peer, user, request)
	case "list_groups":
		groups, err := s.store.ListGroups(ctx, user)
		return commandResult(response{Type: "groups", User: &user, Groups: groups}, err)
	case "create_group":
		name := strings.TrimSpace(request.Name)
		if length := utf8.RuneCountInString(name); length < 2 || length > 40 {
			return commandFailure("group name must contain 2-40 characters")
		}
		inviteCode, _, err := newToken(9)
		if err != nil {
			return nil, err
		}
		group, err := s.store.CreateGroup(ctx, user, name, inviteCode)
		return commandResult(response{Type: "group_created", Group: &group}, err)
	case "join_group":
		inviteCode := strings.TrimSpace(request.InviteCode)
		if inviteCode == "" {
			return commandFailure("invite code is required")
		}
		group, err := s.store.JoinGroup(ctx, user, inviteCode)
		return commandResult(response{Type: "group_joined", Group: &group}, err)
	case "history":
		messages, err := s.store.History(ctx, user, request.GroupID, 100)
		return commandResult(response{Type: "history", Messages: messages}, err)
	case "presence":
		presence, err := s.store.GroupPresence(ctx, user, request.GroupID)
		return commandResult(response{Type: "presence", Presence: presence}, err)
	default:
		return commandFailure("unknown command type")
	}
}

// Only application errors with a documented client meaning are sent in JSON.
func commandResult(result response, err error) ([]byte, error) {
	switch {
	case errors.Is(err, ErrNotMember):
		return commandFailure("not authorized for this group")
	case errors.Is(err, ErrGroupNotFound):
		return commandFailure("invite code is invalid")
	case err != nil:
		return nil, err
	default:
		result.OK = true
		return json.Marshal(result)
	}
}

func commandFailure(reason string) ([]byte, error) {
	return json.Marshal(response{OK: false, Type: "error", Error: reason})
}
