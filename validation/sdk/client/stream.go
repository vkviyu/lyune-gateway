package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// RequestStream describes a bidirectional QUIC stream whose read and write sides can be
// closed or canceled independently. *quic.Stream implements it. Callers can also
// provide their own streams, including test streams that simulate errors and
// half-closes.
type RequestStream interface {
	io.ReadWriteCloser
	Context() context.Context
	StreamID() quic.StreamID
	SetDeadline(time.Time) error
	CancelRead(quic.StreamErrorCode)
	CancelWrite(quic.StreamErrorCode)
}

// RemoteStreamError reports whether the peer canceled a stream direction, for example
// with STOP_SENDING or RESET_STREAM. A peer can stop an upload and still send a
// complete response, so a remote write-side error allows the caller to continue
// reading.
func RemoteStreamError(err error) bool {
	var streamErr *quic.StreamError
	return errors.As(err, &streamErr) && streamErr.Remote
}

// FinishUpload closes the send side with a QUIC FIN. If a remote STOP_SENDING has
// already ended the upload, it returns nil so the caller can still read the response.
//
// quic-go may report the remote stream error from Close or as the cancellation cause in
// the stream's context. Other close errors are returned to the caller.
func FinishUpload(stream RequestStream) error {
	err := stream.Close()
	if err != nil && (RemoteStreamError(err) || RemoteStreamError(context.Cause(stream.Context()))) {
		return nil
	}
	return err
}

// ExchangeOnStream sends one request frame and reads one response frame. It applies the
// context deadline to the stream and uses FinishUpload to close the send side. If the
// response lacks FlagEOF, it cancels the read side and returns an error.
func ExchangeOnStream(ctx context.Context, stream RequestStream, request *protocol.Frame) (*protocol.Frame, error) {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	if err := protocol.WriteFrame(stream, request); err != nil && !RemoteStreamError(err) {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return nil, fmt.Errorf("write request: %w", err)
	}
	if err := FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return nil, fmt.Errorf("finish request: %w", err)
	}
	response, err := protocol.ReadFrame(stream)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if !response.Header.Flags.IsEOF() {
		stream.CancelRead(1)
		return nil, errors.New("one-shot response did not carry EOF")
	}
	return response, nil
}

// ExchangeStreamBody writes the request frame, closes the send side, and reads the
// response OPEN and any subsequent DATA frames through FlagEOF.
//
// It returns the OPEN header and the concatenated body. A remote STOP_SENDING during
// the write or half-close still allows the response to be read.
func ExchangeStreamBody(ctx context.Context, stream RequestStream, request *protocol.Frame) (protocol.Header, []byte, error) {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	if err := protocol.WriteFrame(stream, request); err != nil && !RemoteStreamError(err) {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return protocol.Header{}, nil, fmt.Errorf("write request: %w", err)
	}
	if err := FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return protocol.Header{}, nil, fmt.Errorf("finish request: %w", err)
	}

	first, err := protocol.ReadFrame(stream)
	if err != nil {
		return protocol.Header{}, nil, fmt.Errorf("read response: %w", err)
	}
	if first.Header.Type != protocol.FrameOpen {
		stream.CancelRead(1)
		return protocol.Header{}, nil, errors.New("response stream did not begin with OPEN")
	}
	if first.Header.Flags.IsEOF() {
		return first.Header, first.Body, nil
	}

	assembled := append([]byte(nil), first.Body...)
	for {
		chunk, err := protocol.ReadFrame(stream)
		if err != nil {
			stream.CancelRead(1)
			return protocol.Header{}, nil, fmt.Errorf("read response continuation: %w", err)
		}
		if chunk.Header.Type != protocol.FrameData {
			stream.CancelRead(1)
			return protocol.Header{}, nil, errors.New("unexpected non-DATA continuation frame")
		}
		assembled = append(assembled, chunk.Body...)
		if chunk.Header.Flags.IsEOF() {
			return first.Header, assembled, nil
		}
	}
}

// SendNoResponseOnStream sends one ResponseNone request and waits for the gateway's
// empty FIN. It returns nil on a clean FIN, a *GatewayError for a ControlGatewayError
// rejection, or an error for an unexpected application response.
func SendNoResponseOnStream(ctx context.Context, stream RequestStream, request *protocol.Frame) error {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	if err := protocol.WriteFrame(stream, request); err != nil && !RemoteStreamError(err) {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return fmt.Errorf("write no-response request: %w", err)
	}
	if err := FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return fmt.Errorf("finish no-response request: %w", err)
	}
	response, err := protocol.ReadFrame(stream)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("finish no-response exchange: %w", err)
	}
	if response.Header.DestKind == protocol.DestGateway && response.Header.RouteKey == protocol.ControlGatewayError {
		return &GatewayError{Reason: string(response.Body)}
	}
	return errors.New("no-response exchange unexpectedly returned an application frame")
}
