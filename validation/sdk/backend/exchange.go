package backend

import (
	"errors"
	"io"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/sequence"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// A request and its response share one QUIC stream but have independent
// lifetimes. Only the reader touches input, and only the writer touches output.
type exchangeStream interface {
	io.ReadWriteCloser
	CancelRead(quic.StreamErrorCode)
	CancelWrite(quic.StreamErrorCode)
}

type inputState uint8

const (
	receiving inputState = iota
	receivedEOF
	stopped
)

type outputState uint8

const (
	awaitingOpen outputState = iota
	streaming
	closed
)

// Exchange has independent request and response halves. The handler may use one
// reader and one writer concurrently, and must join both before returning.
// Open is the already-decoded request header and first chunk. Treat it as read-only.
type Exchange struct {
	Open   *protocol.Frame
	Peer   *Peer
	stream exchangeStream
	input  inputState
	output outputState
}

func openExchange(p *Peer, stream exchangeStream) (*Exchange, error) {
	first, err := sequence.ReadOpen(stream)
	if err != nil {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return nil, err
	}
	x := &Exchange{Open: first, Peer: p, stream: stream}
	if first.Header.Flags.IsEOF() {
		x.input = receivedEOF
	}
	return x, nil
}

// ReadData returns subsequent DATA frames, then io.EOF after the application's EOF.
func (x *Exchange) ReadData() (*protocol.Frame, error) {
	if x.input != receiving {
		return nil, io.EOF
	}
	frame, err := sequence.ReadData(x.stream)
	if err != nil {
		x.stream.CancelRead(1)
		x.input = stopped
		return nil, err
	}
	if frame.Header.Flags.IsEOF() {
		x.input = receivedEOF
	}
	return frame, nil
}

// StopReading cancels an unfinished request and leaves the response writable.
func (x *Exchange) StopReading() {
	if x.input == receiving {
		x.stream.CancelRead(0)
		x.input = stopped
	}
}

// Respond sends the next service response chunk. final closes only the sending half.
func (x *Exchange) Respond(body []byte, final bool) error {
	h := x.Open.Header
	if h.DestKind != protocol.DestService {
		return errors.New("Respond requires a service exchange")
	}
	var flags protocol.Flags
	if final {
		flags = protocol.FlagEOF
	}
	var f *protocol.Frame
	var err error
	if x.output == streaming {
		f, err = protocol.NewData(flags, body)
	} else {
		f, err = protocol.NewOpen(protocol.DestService, h.Group, h.RouteKey, protocol.ResponseNone, flags, body)
	}
	if err != nil {
		return err
	}
	return x.WriteFrame(f)
}

// WriteFrame is the low-level response writer, including Gateway control responses.
func (x *Exchange) WriteFrame(f *protocol.Frame) error {
	if x.Open.Header.Response == protocol.ResponseNone {
		return errors.New("request allows no application response")
	}
	if x.output == closed {
		return io.ErrClosedPipe
	}
	expected := protocol.FrameOpen
	if x.output == streaming {
		expected = protocol.FrameData
	}
	if f == nil || f.Header.Type != expected {
		return errors.New("expected response OPEN followed by DATA")
	}
	if err := protocol.WriteFrame(x.stream, f); err != nil {
		x.stream.CancelWrite(1)
		x.output = closed
		return err
	}
	x.output = streaming
	if f.Header.Flags.IsEOF() {
		x.output = closed
		return x.stream.Close()
	}
	return nil
}
