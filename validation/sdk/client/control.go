package client

import (
	"context"
	"errors"
	"fmt"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// AuthGrant holds the result of successful gateway admission.
type AuthGrant = protocol.AuthGrant

// AuthError distinguishes a denied credential from a gateway routing error.
type AuthError struct{ Reason string }

func (e *AuthError) Error() string { return "authentication rejected: " + e.Reason }

// Authenticate sends the opaque credentials in a single ControlAuthRequest (0x10) frame
// on a new bidirectional stream. The frame body is limited to protocol.MaxBodySize
// bytes.
//
// Success records the destination ID and admission TTL in Status and returns the grant
// with the backend's application data. ControlAuthFailure returns an *AuthError with the
// rejection reason. ControlGatewayError returns a *GatewayError.
func (c *Client) Authenticate(ctx context.Context, credentials []byte) (AuthGrant, error) {
	response, err := c.control(ctx, protocol.ControlAuthRequest, protocol.ControlAuthSuccess, credentials)
	if err != nil {
		return AuthGrant{}, err
	}

	destID, ttl, opaque, err := protocol.ParseAuthGrant(response.Body)
	if err != nil {
		return AuthGrant{}, fmt.Errorf("parse auth grant: %w", err)
	}
	c.mu.Lock()
	c.status.DestID = destID
	c.status.AdmissionTTL = ttl
	c.mu.Unlock()
	return AuthGrant{
		DestID:     destID,
		TTLSeconds: ttl,
		Opaque:     append([]byte(nil), opaque...),
	}, nil
}

// Ping sends ControlPing (0x02) and returns the payload echoed by ControlPong (0x03).
// Callers can time the exchange to measure application-level round-trip latency.
func (c *Client) Ping(ctx context.Context, payload []byte) ([]byte, error) {
	response, err := c.control(ctx, protocol.ControlPing, protocol.ControlPong, payload)
	if err != nil {
		return nil, err
	}
	return response.Body, nil
}

// Heartbeat checks gateway liveness without contacting a backend service.
func (c *Client) Heartbeat(ctx context.Context) error {
	response, err := c.control(ctx, protocol.ControlHeartbeat, protocol.ControlHeartbeatAck, nil)
	if err != nil {
		return err
	}
	if len(response.Body) != 0 {
		return errors.New("unexpected heartbeat payload")
	}
	return nil
}

func (c *Client) control(ctx context.Context, code, want uint8, payload []byte) (*protocol.Frame, error) {
	request, err := protocol.NewOpen(protocol.DestGateway, 0, code, protocol.ResponseRequired, protocol.FlagEOF, payload)
	if err != nil {
		return nil, err
	}
	response, err := c.Exchange(ctx, request)
	if err != nil {
		return nil, err
	}
	h := response.Header
	if h.DestKind != protocol.DestGateway || h.Group != 0 {
		return nil, errors.New("invalid gateway control response")
	}
	if h.RouteKey == protocol.ControlGatewayError {
		return nil, &GatewayError{Reason: string(response.Body)}
	}
	if code == protocol.ControlAuthRequest && h.RouteKey == protocol.ControlAuthFailure {
		return nil, &AuthError{Reason: string(response.Body)}
	}
	if h.RouteKey != want {
		return nil, fmt.Errorf("unexpected gateway response 0x%02x for control 0x%02x", h.RouteKey, code)
	}
	return response, nil
}
