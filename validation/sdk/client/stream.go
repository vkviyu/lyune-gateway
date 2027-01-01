package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/sequence"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// RequestStream describes a bidirectional stream whose read and write sides can be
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

// BidiStream is the low-level stream returned by OpenBidiStream and
// AcceptStream. Deadlines are independent and can interrupt blocked I/O.
// A zero time clears a deadline. Context tracks the local send direction.
type BidiStream interface {
	RequestStream
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
}

// RemoteStreamError reports whether the peer canceled a stream direction, for example
// with STOP_SENDING or RESET_STREAM. A peer can stop an upload and still send a
// complete response, so a remote write-side error allows the caller to continue
// reading.
func RemoteStreamError(err error) bool {
	var streamErr *quic.StreamError
	var wssErr *WSSStreamError
	return errors.As(err, &streamErr) && streamErr.Remote || errors.As(err, &wssErr) && wssErr.Remote
}

// FinishUpload closes the send side with a transport FIN. If a remote STOP_SENDING has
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

// runExchange owns the stream for one upload and its response. The caller
// chooses how to consume the response. A remote STOP only ends the upload.
func runExchange(ctx context.Context, stream RequestStream, request *protocol.Frame, read func() error) error {
	if err := ctx.Err(); err != nil {
		abort(stream)
		return err
	}
	deadline, _ := ctx.Deadline()
	if err := stream.SetDeadline(deadline); err != nil {
		abort(stream)
		return fmt.Errorf("set stream deadline: %w", err)
	}

	// A deadline alone cannot wake a read when the caller cancels early.
	// Join the callback before returning ownership to the caller.
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		abort(stream)
		close(done)
	})
	err := upload(stream, request)
	uploadFailed := err != nil
	if err == nil {
		err = read()
	}
	if !stop() {
		<-done
		return ctx.Err()
	}
	// Only one path owns cancellation. Never race a second reset against
	// the context callback, or send a STOP for a valid gateway rejection.
	if uploadFailed {
		abort(stream)
	} else if isInvalidResponse(err) {
		stream.CancelRead(1)
	}
	return err
}

func abort(stream RequestStream) {
	stream.CancelRead(1)
	stream.CancelWrite(1)
}

func upload(stream RequestStream, request *protocol.Frame) error {
	if err := writeFrame(stream, request, true); err != nil {
		if RemoteStreamError(err) {
			return FinishUpload(stream)
		}
		return fmt.Errorf("write request: %w", err)
	}
	return nil
}

var (
	errMissingEOF         = errors.New("one-shot response did not carry EOF")
	errUnexpectedResponse = errors.New("no-response exchange unexpectedly returned an application frame")
)

func isInvalidResponse(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, errMissingEOF) || errors.Is(err, errUnexpectedResponse) ||
		errors.Is(err, sequence.ErrExpectedOpen) || errors.Is(err, sequence.ErrExpectedData) ||
		errors.Is(err, protocol.ErrUnknownFrameType) || errors.Is(err, protocol.ErrUnknownDestKind) ||
		errors.Is(err, protocol.ErrUnknownResponse) || errors.Is(err, protocol.ErrReservedBits) ||
		errors.Is(err, protocol.ErrMessageTooLarge) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, sequence.ErrTrailingBytes) ||
		errors.Is(err, os.ErrDeadlineExceeded)
}

// responseState is owned by the reader. The send direction may still be
// active after the final frame or a rejection has consumed the transport FIN.
type responseState uint8

const (
	expectOpen responseState = iota
	expectEmpty
	expectData
	responseDone
)

func gatewayRejection(f *protocol.Frame) bool {
	return f.Header.DestKind == protocol.DestGateway && f.Header.RouteKey == protocol.ControlGatewayError
}

// next checks the wire contract and preserves the original header. Higher
// level service calls translate a complete gateway rejection to GatewayError.
func (state *responseState) next(r io.Reader) (*protocol.Frame, error) {
	var f *protocol.Frame
	var err error
	switch *state {
	case responseDone:
		return nil, io.EOF
	case expectData:
		f, err = sequence.ReadData(r)
	default:
		f, err = sequence.ReadOpen(r)
		if err == io.EOF {
			if *state != expectEmpty {
				return nil, io.ErrUnexpectedEOF
			}
			*state = responseDone
			return nil, io.EOF
		}
	}
	if err != nil {
		return nil, err
	}
	if gatewayRejection(f) {
		if !f.Header.Flags.IsEOF() {
			return nil, errMissingEOF
		}
	} else if *state == expectEmpty {
		return nil, errUnexpectedResponse
	}
	if f.Header.Flags.IsEOF() {
		if err := sequence.Finish(r); err != nil {
			return nil, err
		}
		*state = responseDone
	} else {
		*state = expectData
	}
	return f, nil
}

// ExchangeOnStream sends one request frame and reads one frame through FIN. It applies the
// context deadline to the stream and uses FinishUpload to close the send side. If the
// response lacks FlagEOF, it cancels the read side and returns an error.
func ExchangeOnStream(ctx context.Context, stream RequestStream, request *protocol.Frame) (*protocol.Frame, error) {
	var response *protocol.Frame
	err := runExchange(ctx, stream, request, func() error {
		state := expectOpen
		first, err := state.next(stream)
		if err != nil {
			return fmt.Errorf("read response: %w", err)
		}
		if !first.Header.Flags.IsEOF() {
			return errMissingEOF
		}
		response = first
		return nil
	})
	if err != nil {
		return nil, err
	}
	return response, nil
}

// ExchangeStreamBody writes the request frame, closes the send side, and reads the
// response OPEN and any subsequent DATA frames through FlagEOF.
//
// It returns the OPEN header and up to DefaultMessageLimit bytes. For larger
// responses use RequestStream or RequestTo. Remote STOP only ends the upload.
func ExchangeStreamBody(ctx context.Context, stream RequestStream, request *protocol.Frame) (protocol.Header, []byte, error) {
	var header protocol.Header
	var body []byte
	err := runExchange(ctx, stream, request, func() error {
		state := expectOpen
		var err error
		body, err = sequence.Collect(func() ([]byte, error) {
			f, err := state.next(stream)
			if err != nil {
				return nil, err
			}
			if f.Header.Type == protocol.FrameOpen {
				header = f.Header
			}
			return f.Body, nil
		}, DefaultMessageLimit)
		return err
	})
	if err != nil {
		return protocol.Header{}, nil, err
	}
	return header, body, nil
}

// SendNoResponseOnStream sends one ResponseNone request and waits for the gateway's
// empty FIN. It returns nil on a clean FIN, a *GatewayError for a ControlGatewayError
// rejection, or an error for an unexpected application response.
func SendNoResponseOnStream(ctx context.Context, stream RequestStream, request *protocol.Frame) error {
	return runExchange(ctx, stream, request, func() error {
		state := expectEmpty
		response, err := state.next(stream)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("finish no-response exchange: %w", err)
		}
		return &GatewayError{Reason: string(response.Body)}
	})
}
