package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/client-agent/sdk/wire"
)

type RequestStream interface {
	io.ReadWriteCloser
	Context() context.Context
	StreamID() quic.StreamID
	SetDeadline(time.Time) error
	CancelRead(quic.StreamErrorCode)
	CancelWrite(quic.StreamErrorCode)
}

func RemoteStreamError(err error) bool {
	var streamErr *quic.StreamError
	return errors.As(err, &streamErr) && streamErr.Remote
}

func FinishUpload(stream RequestStream) error {
	err := stream.Close()
	// quic-go v0.59 Close returns an untyped error for a canceled sender.
	// Its send-side context preserves the typed STOP_SENDING cause.
	if err != nil && (RemoteStreamError(err) || RemoteStreamError(context.Cause(stream.Context()))) {
		return nil
	}
	return err
}

func ExchangeOnStream(ctx context.Context, stream RequestStream, request *wire.Frame) (*wire.Frame, error) {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	if err := wire.WriteFrame(stream, request); err != nil && !RemoteStreamError(err) {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return nil, fmt.Errorf("write request: %w", err)
	}
	if err := FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return nil, fmt.Errorf("finish request: %w", err)
	}
	response, err := wire.ReadFrame(stream)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if !response.Header.Flags.IsEOF() {
		stream.CancelRead(1)
		return nil, errors.New("one-shot response did not carry EOF")
	}
	return response, nil
}

// ExchangeStreamBody writes request, half-closes the upload side while
// tolerating remote STOP_SENDING, and reassembles an OPEN + 0..N DATA response
// sequence up to its EOF frame.
func ExchangeStreamBody(ctx context.Context, stream RequestStream, request *wire.Frame) (wire.Header, []byte, error) {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	if err := wire.WriteFrame(stream, request); err != nil && !RemoteStreamError(err) {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return wire.Header{}, nil, fmt.Errorf("write request: %w", err)
	}
	if err := FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return wire.Header{}, nil, fmt.Errorf("finish request: %w", err)
	}

	first, err := wire.ReadFrame(stream)
	if err != nil {
		return wire.Header{}, nil, fmt.Errorf("read response: %w", err)
	}
	if first.Header.Type != wire.FrameOpen {
		stream.CancelRead(1)
		return wire.Header{}, nil, errors.New("response stream did not begin with OPEN")
	}
	if first.Header.Flags.IsEOF() {
		return first.Header, first.Body, nil
	}

	assembled := append([]byte(nil), first.Body...)
	for {
		chunk, err := wire.ReadFrame(stream)
		if err != nil {
			stream.CancelRead(1)
			return wire.Header{}, nil, fmt.Errorf("read response continuation: %w", err)
		}
		if chunk.Header.Type != wire.FrameData {
			stream.CancelRead(1)
			return wire.Header{}, nil, errors.New("unexpected non-DATA continuation frame")
		}
		assembled = append(assembled, chunk.Body...)
		if chunk.Header.Flags.IsEOF() {
			return first.Header, assembled, nil
		}
	}
}

func SendNoResponseOnStream(ctx context.Context, stream RequestStream, request *wire.Frame) error {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	if err := wire.WriteFrame(stream, request); err != nil && !RemoteStreamError(err) {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return fmt.Errorf("write no-response request: %w", err)
	}
	if err := FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return fmt.Errorf("finish no-response request: %w", err)
	}
	response, err := wire.ReadFrame(stream)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("finish no-response exchange: %w", err)
	}
	if response.Header.DestKind == wire.DestGateway && response.Header.RouteKey == wire.ControlGatewayError {
		return &GatewayError{Reason: string(response.Body)}
	}
	return errors.New("no-response exchange unexpectedly returned an application frame")
}
