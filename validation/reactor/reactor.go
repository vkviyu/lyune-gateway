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

// Request is a complete service request.
type Request struct {
	Peer     *backend.Peer
	Body     []byte
	Response protocol.ResponseMode
}

// ServiceHandler returns the application payload of a non-streaming request.
type ServiceHandler func(context.Context, Request) ([]byte, error)

type route struct{ group, key uint8 }

// App routes requests on a backend listener. Construct it with New and register each handler once before serving.
type App struct {
	auth      AuthHandler
	lifecycle LifecycleHandler
	routes    map[route]backend.Handler
	fallback  backend.Handler
}

// New constructs an empty application. Register handlers before serving.
func New() *App { return &App{routes: make(map[route]backend.Handler)} }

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
	a.HandleStream(group, key, serviceHandler(h, func(x *backend.Exchange) ([]byte, error) {
		if !x.Open.Header.Flags.IsEOF() {
			return nil, errors.New("service requires a single-frame request")
		}
		return x.Open.Body, nil
	}))
}

// HandleBuffered accepts single-frame and fragmented uploads. The handler runs
// once, only after a complete request within maxBytes has arrived. Register
// HandleStream for incremental processing or responses during upload.
func (a *App) HandleBuffered(group, key uint8, maxBytes int, h ServiceHandler) {
	if maxBytes < 0 {
		panic("negative request limit")
	}
	a.HandleStream(group, key, serviceHandler(h, func(x *backend.Exchange) ([]byte, error) {
		return x.ReadAll(maxBytes)
	}))
}

func serviceHandler(h ServiceHandler, read func(*backend.Exchange) ([]byte, error)) backend.Handler {
	if h == nil {
		panic("nil service handler")
	}
	return func(ctx context.Context, x *backend.Exchange) error {
		body, err := read(x)
		if err != nil {
			return err
		}
		req := Request{Peer: x.Peer, Body: body, Response: x.Open.Header.Response}
		reply, err := h(ctx, req)
		if err != nil || req.Response == protocol.ResponseNone {
			return err
		}
		return x.RespondBytes(reply)
	}
}

// Handler exposes the same application dispatcher to other backend transports.
func (a *App) Handler() backend.Handler { return a.dispatch }

// Serve runs the application until the context is canceled.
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
		return a.control(ctx, x)
	default:
		return errors.New("unsupported backend destination")
	}
}
