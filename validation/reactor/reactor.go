// Package reactor dispatches Gateway backend exchanges to application handlers.
// Construct and register handlers before calling Serve. Handlers can run concurrently.
package reactor

import (
	"context"
	"errors"
	"fmt"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

type AuthRequest struct {
	Realm       uint16
	ConnToken   protocol.ConnToken
	Credentials []byte
}
type AuthGrant = protocol.AuthGrant
type AuthHandler func(context.Context, AuthRequest) (AuthGrant, error)
type LifecycleHandler func(ctx context.Context, event protocol.SessionLifecycle, online bool) error

// Deny creates an authentication rejection. Its reason is visible to the client.
func Deny(reason string) error { return denial(reason) }

type denial string

func (d denial) Error() string { return string(d) }

// Request is a complete, single-frame service request.
type Request struct {
	Peer     *backend.Peer
	Body     []byte
	Response protocol.ResponseMode
}
type ServiceHandler func(context.Context, Request) ([]byte, error)
type route struct{ group, key uint8 }

// App routes requests on a backend listener. Construct it with New and register each handler once before serving.
type App struct {
	auth      AuthHandler
	lifecycle LifecycleHandler
	routes    map[route]backend.Handler
	fallback  backend.Handler
}

func New() *App { return &App{routes: make(map[route]backend.Handler)} }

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

// HandleFallback receives service requests for unregistered routes.
func (a *App) HandleFallback(h backend.Handler) {
	if h == nil || a.fallback != nil {
		panic("invalid or duplicate fallback handler")
	}
	a.fallback = h
}

// HandleStream registers a handler that owns both halves of a service exchange.
func (a *App) HandleStream(group, key uint8, h backend.Handler) {
	r := route{group, key}
	if h == nil || a.routes[r] != nil {
		panic(fmt.Sprintf("invalid or duplicate handler for route %d/%d", group, key))
	}
	a.routes[r] = h
}

// HandleService registers a one-frame request handler. For ResponseNone the
// handler still runs, and its return value is discarded.
func (a *App) HandleService(group, key uint8, h ServiceHandler) {
	if h == nil {
		panic("nil service handler")
	}
	a.HandleStream(group, key, func(ctx context.Context, x *backend.Exchange) error {
		open := x.Open
		if !open.Header.Flags.IsEOF() {
			return errors.New("service requires a single-frame request")
		}
		body, err := h(ctx, Request{Peer: x.Peer, Body: open.Body, Response: open.Header.Response})
		if err != nil || open.Header.Response == protocol.ResponseNone {
			return err
		}
		return x.Respond(body, true)
	})
}

func (a *App) Serve(ctx context.Context, cfg backend.Config) error {
	return backend.Serve(ctx, cfg, a.dispatch)
}

func (a *App) dispatch(ctx context.Context, x *backend.Exchange) error {
	h := x.Open.Header
	switch h.DestKind {
	case protocol.DestService:
		handle := a.routes[route{h.Group, h.RouteKey}]
		if handle == nil {
			handle = a.fallback
		}
		if handle == nil {
			return fmt.Errorf("unregistered service route %d/%d", h.Group, h.RouteKey)
		}
		return handle(ctx, x)
	case protocol.DestGateway:
		switch h.RouteKey {
		case protocol.ControlAuthRequest:
			return a.authenticate(ctx, x)
		case protocol.ControlSessionOnline, protocol.ControlSessionOffline:
			if !h.Flags.IsEOF() || h.Response != protocol.ResponseNone {
				return errors.New("expected single-frame no-response lifecycle event")
			}
			event, err := protocol.ParseSessionLifecycle(x.Open.Body)
			if err != nil || a.lifecycle == nil {
				return err
			}
			return a.lifecycle(ctx, event, h.RouteKey == protocol.ControlSessionOnline)
		}
	}
	return errors.New("unsupported backend destination or control")
}

func (a *App) authenticate(ctx context.Context, x *backend.Exchange) error {
	if x.Open.Header.Response != protocol.ResponseRequired {
		return errors.New("authentication requires a response")
	}
	realm, token, credentials, err := protocol.ParseAuthContext(x.Open.Body)
	if err != nil || !x.Open.Header.Flags.IsEOF() {
		return authReply(x, protocol.ControlAuthFailure, []byte("invalid authentication context"))
	}
	if a.auth == nil {
		return authReply(x, protocol.ControlAuthFailure, []byte("authentication unavailable"))
	}
	grant, err := a.auth(ctx, AuthRequest{Realm: realm, ConnToken: token, Credentials: credentials})
	if err != nil {
		var rejected denial
		if errors.As(err, &rejected) {
			return authReply(x, protocol.ControlAuthFailure, []byte(rejected))
		}
		return err
	}
	body, err := protocol.BuildAuthGrant(grant.DestID, grant.TTLSeconds, grant.Opaque)
	if err != nil {
		return err
	}
	return authReply(x, protocol.ControlAuthSuccess, body)
}

func authReply(x *backend.Exchange, code uint8, body []byte) error {
	frame, err := protocol.NewOpen(protocol.DestGateway, 0, code, protocol.ResponseNone, protocol.FlagEOF, body)
	if err != nil {
		return err
	}
	return x.WriteFrame(frame)
}
