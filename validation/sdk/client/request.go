package client

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	// DefaultExchangeTimeout applies to Authenticate, Request, Ping and Exchange
	// when the caller's context has no deadline.
	DefaultExchangeTimeout = 12 * time.Second
	// DefaultNoResponseTimeout is how long SendNoResponse waits for the gateway's
	// empty FIN when the caller's context has no deadline.
	DefaultNoResponseTimeout = 4 * time.Second
)

// GatewayError carries the reason for a ControlGatewayError (0xF0) response. The
// gateway can reject an exchange for a missing route, missing admission, an exhausted
// quota or an unavailable backend.
//
// Use errors.As to identify this stream-level rejection. Subsequent requests can reuse
// the connection.
type GatewayError struct {
	Reason string
}

func (e *GatewayError) Error() string {
	return e.Reason
}

// Request sends body to the service route (group, routeKey) in one OPEN frame with
// FlagEOF. The request body is limited to protocol.MaxBodySize bytes. For a fragmented
// upload, open a stream with Conn().OpenStreamSync and write the OPEN and DATA frames
// directly.
//
// Request returns the complete response body, joining any DATA frames after the opening
// frame. A response can therefore exceed the single-frame size limit. A remote
// STOP_SENDING ends the upload while still allowing the response to be read. A gateway
// rejection returns a *GatewayError.
//
// If parent has no deadline, Request uses DefaultExchangeTimeout.
func (c *Client) Request(parent context.Context, group, routeKey uint8, body []byte) ([]byte, error) {
	request, err := protocol.NewOpen(protocol.DestService, group, routeKey, protocol.ResponseRequired, protocol.FlagEOF, body)
	if err != nil {
		return nil, err
	}
	call, err := c.openRequest(parent, DefaultExchangeTimeout)
	if err != nil {
		return nil, err
	}
	defer call.cancel()
	header, responseBody, err := ExchangeStreamBody(call.ctx, call.stream, request)
	if err != nil {
		return nil, err
	}
	if header.DestKind == protocol.DestGateway && header.RouteKey == protocol.ControlGatewayError {
		return nil, &GatewayError{Reason: string(responseBody)}
	}
	if header.DestKind != protocol.DestService {
		return nil, errors.New("gateway returned an invalid service response")
	}
	return responseBody, nil
}

// SendNoResponse sends a ResponseNone request to the service route (group, routeKey),
// for example a typing notification.
//
// A nil error means the gateway accepted the request for forwarding and returned an
// empty FIN. Backend processing may still be in progress. An admission, route or quota
// rejection returns a *GatewayError.
func (c *Client) SendNoResponse(parent context.Context, group, routeKey uint8, body []byte) error {
	request, err := protocol.NewOpen(protocol.DestService, group, routeKey, protocol.ResponseNone, protocol.FlagEOF, body)
	if err != nil {
		return err
	}
	call, err := c.openRequest(parent, DefaultNoResponseTimeout)
	if err != nil {
		return err
	}
	defer call.cancel()
	return SendNoResponseOnStream(call.ctx, call.stream, request)
}

// Exchange sends one request frame on a new bidirectional stream and returns a single
// response frame carrying FlagEOF. Use it for custom control frames or to inspect the
// response header.
func (c *Client) Exchange(parent context.Context, request *protocol.Frame) (*protocol.Frame, error) {
	call, err := c.openRequest(parent, DefaultExchangeTimeout)
	if err != nil {
		return nil, err
	}
	defer call.cancel()
	return ExchangeOnStream(call.ctx, call.stream, request)
}

type requestStream struct {
	ctx    context.Context
	cancel context.CancelFunc
	stream *quic.Stream
}

func (c *Client) openRequest(parent context.Context, timeout time.Duration) (requestStream, error) {
	ctx, cancel := withDefaultTimeout(parent, timeout)
	stream, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		cancel()
		return requestStream{}, fmt.Errorf("open QUIC stream: %w", err)
	}
	return requestStream{ctx: ctx, cancel: cancel, stream: stream}, nil
}

func withDefaultTimeout(parent context.Context, fallback time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := parent.Deadline(); ok {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, fallback)
}
