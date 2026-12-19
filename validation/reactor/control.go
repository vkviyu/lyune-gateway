package reactor

import (
	"context"
	"errors"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// AuthRequest separates the gateway-owned identity from application credentials.
type AuthRequest struct {
	Realm       uint16
	ConnToken   protocol.ConnToken
	Credentials []byte
}

// AuthGrant contains the routing identity, lease and application data.
type AuthGrant = protocol.AuthGrant

// AuthHandler verifies credentials and may return Deny to reject them.
type AuthHandler func(context.Context, AuthRequest) (AuthGrant, error)

// LifecycleHandler receives admissions, renewals and disconnections.
type LifecycleHandler func(ctx context.Context, event protocol.SessionLifecycle, online bool) error

// Deny creates an authentication rejection. Its reason is visible to the client.
func Deny(reason string) error { return denial(reason) }

type denial string

func (d denial) Error() string { return string(d) }

// HandleAuth registers the account service called for incoming authentication requests.
func (a *App) HandleAuth(h AuthHandler) {
	if h == nil || a.auth != nil {
		panic("invalid or duplicate auth handler")
	}
	a.auth = h
}

// HandleLifecycle registers the receiver for session online, renewal and offline events.
func (a *App) HandleLifecycle(h LifecycleHandler) {
	if h == nil || a.lifecycle != nil {
		panic("invalid or duplicate lifecycle handler")
	}
	a.lifecycle = h
}

func (a *App) control(ctx context.Context, x *backend.Exchange) error {
	h := x.Open.Header
	switch h.RouteKey {
	case protocol.ControlAuthRequest:
		reply, err := a.authResponse(ctx, x.Open)
		if err != nil {
			return err
		}
		return x.WriteFrame(reply)
	case protocol.ControlSessionOnline, protocol.ControlSessionOffline:
		if !h.Flags.IsEOF() || h.Response != protocol.ResponseNone {
			return errors.New("expected single-frame no-response lifecycle event")
		}
		event, err := protocol.ParseSessionLifecycle(x.Open.Body)
		if err != nil {
			return err
		}
		if a.lifecycle == nil {
			return nil
		}
		return a.lifecycle(ctx, event, h.RouteKey == protocol.ControlSessionOnline)
	default:
		return errors.New("unsupported backend control")
	}
}

// Only a deliberate denial can expose an application's error text. Internal
// failures go back to the SDK for its generic gateway error or stream reset.
func (a *App) authResponse(ctx context.Context, open *protocol.Frame) (*protocol.Frame, error) {
	if open.Header.Response != protocol.ResponseRequired {
		return nil, errors.New("authentication requires a response")
	}
	realm, token, credentials, err := protocol.ParseAuthContext(open.Body)
	if err != nil || !open.Header.Flags.IsEOF() {
		return authReply(protocol.ControlAuthFailure, []byte("invalid authentication context"))
	}
	if a.auth == nil {
		return authReply(protocol.ControlAuthFailure, []byte("authentication unavailable"))
	}
	grant, err := a.auth(ctx, AuthRequest{Realm: realm, ConnToken: token, Credentials: credentials})
	if err != nil {
		var rejected denial
		if errors.As(err, &rejected) {
			return authReply(protocol.ControlAuthFailure, []byte(rejected))
		}
		return nil, err
	}
	body, err := protocol.BuildAuthGrant(grant.DestID, grant.TTLSeconds, grant.Opaque)
	if err != nil {
		return nil, err
	}
	return authReply(protocol.ControlAuthSuccess, body)
}

func authReply(code uint8, body []byte) (*protocol.Frame, error) {
	return protocol.NewOpen(protocol.DestGateway, 0, code, protocol.ResponseNone, protocol.FlagEOF, body)
}
