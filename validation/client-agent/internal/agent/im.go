package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
)

const (
	imGroup = 1
	imRoute = 2
)

type imUser struct {
	ID       uint64 `json:"id"`
	Username string `json:"username"`
}

type imSessionStatus struct {
	SessionID          string  `json:"session_id"`
	Connected          bool    `json:"connected"`
	Authenticated      bool    `json:"authenticated"`
	Target             string  `json:"target,omitempty"`
	ALPN               string  `json:"alpn,omitempty"`
	LocalAddress       string  `json:"local_address,omitempty"`
	RemoteAddress      string  `json:"remote_address,omitempty"`
	ConnectedAt        string  `json:"connected_at,omitempty"`
	DestID             uint64  `json:"dest_id,omitempty"`
	AdmissionTTL       uint32  `json:"admission_ttl_seconds,omitempty"`
	User               *imUser `json:"user,omitempty"`
	ConnectionClosedBy string  `json:"connection_closed_by,omitempty"`
}

type imAuthRequest struct {
	SessionID  string `json:"session_id,omitempty"`
	Address    string `json:"address,omitempty"`
	ServerName string `json:"server_name,omitempty"`
	Insecure   bool   `json:"insecure_skip_verify"`
	Action     string `json:"action"`
	Username   string `json:"username"`
	Password   string `json:"password"`
}

type imCommandRequest struct {
	SessionID  string `json:"session_id"`
	Type       string `json:"type"`
	Name       string `json:"name,omitempty"`
	InviteCode string `json:"invite_code,omitempty"`
	GroupID    uint64 `json:"group_id,omitempty"`
	Text       string `json:"text,omitempty"`
}

type imAuthPayload struct {
	OK        bool    `json:"ok"`
	Type      string  `json:"type"`
	Token     string  `json:"token"`
	ExpiresAt string  `json:"expires_at"`
	User      *imUser `json:"user"`
}

func (s *imAppSession) authenticate(ctx context.Context, action, username, password string) error {
	credentials, err := json.Marshal(map[string]string{
		"action":   action,
		"username": username,
		"password": password,
	})
	if err != nil {
		return err
	}
	grant, err := s.cli.Authenticate(ctx, credentials)
	if err != nil {
		return err
	}
	var payload imAuthPayload
	if err := json.Unmarshal(grant.Opaque, &payload); err != nil || !payload.OK || payload.Token == "" || payload.User == nil {
		return errors.New("authentication service returned an invalid application session")
	}
	s.mu.Lock()
	s.token = payload.Token
	s.user = payload.User
	s.mu.Unlock()
	return nil
}

func (s *imAppSession) command(ctx context.Context, request imCommandRequest) (json.RawMessage, error) {
	s.mu.RLock()
	token := s.token
	s.mu.RUnlock()
	if token == "" {
		return nil, errors.New("session is not authenticated")
	}
	body, err := json.Marshal(map[string]any{
		"type":        request.Type,
		"token":       token,
		"name":        request.Name,
		"invite_code": request.InviteCode,
		"group_id":    request.GroupID,
		"text":        request.Text,
	})
	if err != nil {
		return nil, err
	}
	if request.Type == "typing" {
		if err := s.cli.SendNoResponse(ctx, imGroup, imRoute, body); err != nil {
			var gwErr *client.GatewayError
			if errors.As(err, &gwErr) {
				return nil, fmt.Errorf("gateway rejected no-response exchange: %s", gwErr.Reason)
			}
			return nil, err
		}
		return json.RawMessage(`{"ok":true,"type":"accepted"}`), nil
	}

	responseBody, err := s.cli.Request(ctx, imGroup, imRoute, body)
	if err != nil {
		var gwErr *client.GatewayError
		if errors.As(err, &gwErr) {
			return nil, fmt.Errorf("gateway rejected IM exchange: %s", gwErr.Reason)
		}
		return nil, err
	}
	if !json.Valid(responseBody) {
		return nil, errors.New("IM backend returned invalid JSON")
	}
	return json.RawMessage(responseBody), nil
}
