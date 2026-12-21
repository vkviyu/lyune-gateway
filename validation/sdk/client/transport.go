package client

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/wss"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Transport identifies the negotiated client-to-gateway binding.
type Transport string

const (
	TransportQUIC Transport = "quic"
	TransportWSS  Transport = "wss"
)

var (
	// ErrKicked means the gateway revoked this admission. Refresh credentials
	// before reconnecting. ErrRedirected requires selecting a new gateway.
	ErrKicked     = errors.New("gateway revoked admission")
	ErrRedirected = errors.New("gateway redirected this connection")
	// ErrNotQUIC is returned by ActiveConn when the session uses WSS.
	ErrNotQUIC             = errors.New("this client has no raw QUIC connection")
	ErrPushHandlerActive   = errors.New("incoming streams are owned by the configured push or control handler")
	ErrWSSQueueFull        = wss.ErrQueueFull
	ErrWSSSlowReader       = wss.ErrSlowReader
	ErrWSSDatagramTooLarge = wss.ErrDatagramTooLarge
	ErrWSSSubprotocol      = wss.ErrSubprotocol
)

// WSSStreamError describes a stream-level STOP or RESET on a WSS session.
type WSSStreamError = wss.StreamError

// Classify terminal gateway decisions even if the final notice was lost.
// Keep the original transport error available to errors.As.
func classifyClose(err error) error {
	if err == nil {
		return nil
	}
	var raw *quic.ApplicationError
	var ws *wss.CloseError
	switch {
	case errors.As(err, &raw) && raw.Remote:
		switch raw.ErrorCode {
		case 2:
			return fmt.Errorf("%w: %w", ErrKicked, err)
		case 3:
			return fmt.Errorf("%w: %w", ErrRedirected, err)
		}
	case errors.As(err, &ws):
		switch ws.Code {
		case 4002:
			return fmt.Errorf("%w: %w", ErrKicked, err)
		case 4003:
			return fmt.Errorf("%w: %w", ErrRedirected, err)
		}
	}
	return err
}

// A transport creates byte streams. Everything from OPEN/DATA framing up
// through authentication, push dispatch and request limits is shared.
type transportSession interface {
	Context() context.Context
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	ALPN() string
	open(context.Context) (BidiStream, error)
	accept(context.Context) (BidiStream, error)
	SendDatagram([]byte) error
	ReceiveDatagram(context.Context) ([]byte, error)
	close(reason string)
}

type quicSession struct{ *quic.Conn }

func (s quicSession) ALPN() string { return s.ConnectionState().TLS.NegotiatedProtocol }
func (s quicSession) open(ctx context.Context) (BidiStream, error) {
	stream, err := s.OpenStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return stream, nil
}
func (s quicSession) accept(ctx context.Context) (BidiStream, error) {
	stream, err := s.AcceptStream(ctx)
	if err != nil {
		return nil, err
	}
	return stream, nil
}
func (s quicSession) close(reason string) { _ = s.CloseWithError(0, reason) }

type wssSession struct{ *wss.Conn }

func (s wssSession) open(ctx context.Context) (BidiStream, error) {
	stream, err := s.Open(ctx)
	if err != nil {
		return nil, err
	}
	return wssStream{stream}, nil
}
func (s wssSession) accept(ctx context.Context) (BidiStream, error) {
	stream, err := s.Accept(ctx)
	if err != nil {
		return nil, err
	}
	return wssStream{stream}, nil
}
func (s wssSession) close(string) { s.Close() }

// Preserve the low-level Go stream API. Saturate the 32-bit WSS application
// error field exactly as the gateway does.
type wssStream struct{ *wss.Stream }

func (s wssStream) StreamID() quic.StreamID { return quic.StreamID(s.ID()) }
func (s wssStream) CancelRead(code quic.StreamErrorCode) {
	s.Stream.CancelRead(uint32(min(code, math.MaxUint32)))
}
func (s wssStream) CancelWrite(code quic.StreamErrorCode) {
	s.Stream.CancelWrite(uint32(min(code, math.MaxUint32)))
}

// WSS carries the final frame and FIN in one record. Other transports
// implement half-close with Close after the last successful write.
func writeFrame(stream RequestStream, frame *protocol.Frame, final bool) error {
	if w, ok := stream.(wssStream); ok && final {
		data, err := protocol.MarshalFrame(frame)
		if err != nil {
			return err
		}
		return w.WriteFinal(data)
	}
	if err := protocol.WriteFrame(stream, frame); err != nil {
		return err
	}
	if final {
		return FinishUpload(stream)
	}
	return nil
}

// OpenBidiStream reserves a transport-neutral stream. Write the initial
// OPEN promptly, or cancel both directions. WSS orders complete OPENs by ID.
// The context controls allocation only. Use OpenStream for a managed call.
func (c *Client) OpenBidiStream(ctx context.Context) (BidiStream, error) { return c.conn.open(ctx) }

// AcceptStream receives an incoming gateway stream. Do not combine this
// with automatic push or control handlers. The caller owns the reverse FIN.
func (c *Client) AcceptStream(ctx context.Context) (BidiStream, error) {
	if c.handlesIncoming() {
		return nil, ErrPushHandlerActive
	}
	return c.conn.accept(ctx)
}
