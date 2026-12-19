package client

import (
	"context"
	"errors"
	"fmt"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// AuthGrant holds the result of successful gateway admission.
type AuthGrant = protocol.AuthGrant

// Authenticate sends the opaque credentials in a single ControlAuthRequest (0x10) frame
// on a new bidirectional stream. The frame body is limited to protocol.MaxBodySize
// bytes.
//
// Success records the destination ID and admission TTL in Status and returns the grant
// with the backend's application data. ControlAuthFailure returns an error with the
// rejection reason. ControlGatewayError returns a *GatewayError.
func (c *Client) Authenticate(ctx context.Context, credentials []byte) (AuthGrant, error) {
	request, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlAuthRequest, protocol.ResponseRequired, protocol.FlagEOF, credentials)
	if err != nil {
		return AuthGrant{}, err
	}
	response, err := c.Exchange(ctx, request)
	if err != nil {
		return AuthGrant{}, err
	}
	if response.Header.Type != protocol.FrameOpen || response.Header.DestKind != protocol.DestGateway {
		return AuthGrant{}, errors.New("gateway returned an invalid authentication response")
	}
	switch response.Header.RouteKey {
	case protocol.ControlAuthFailure:
		return AuthGrant{}, fmt.Errorf("authentication rejected: %s", response.Body)
	case protocol.ControlGatewayError:
		return AuthGrant{}, &GatewayError{Reason: string(response.Body)}
	case protocol.ControlAuthSuccess:
	default:
		return AuthGrant{}, fmt.Errorf("unexpected authentication control type 0x%02x", response.Header.RouteKey)
	}

	destID, ttl, opaque, err := protocol.ParseAuthGrant(response.Body)
	if err != nil {
		return AuthGrant{}, fmt.Errorf("parse auth grant: %w", err)
	}
	c.mu.Lock()
	c.destID = destID
	c.ttl = ttl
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
	request, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlPing, protocol.ResponseRequired, protocol.FlagEOF, payload)
	if err != nil {
		return nil, err
	}
	response, err := c.Exchange(ctx, request)
	if err != nil {
		return nil, err
	}
	if response.Header.DestKind == protocol.DestGateway && response.Header.RouteKey == protocol.ControlGatewayError {
		return nil, &GatewayError{Reason: string(response.Body)}
	}
	if response.Header.DestKind != protocol.DestGateway || response.Header.RouteKey != protocol.ControlPong {
		return nil, errors.New("gateway returned an invalid pong frame")
	}
	return response.Body, nil
}
