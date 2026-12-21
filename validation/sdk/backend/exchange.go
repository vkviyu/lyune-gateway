package backend

import (
	"errors"
	"io"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Stream adapts one transport exchange to the common handler. ReadData returns
// one validated DATA frame or an error. Close finishes only the response.
// FinishRead consumes a trailing transport FIN when the transport has one.
// Cancellation is directional and must not block an unrelated exchange.
type Stream interface {
	ReadData() (*protocol.Frame, error)
	WriteFrame(*protocol.Frame) error
	Close() error
	FinishRead()
	CancelRead(code uint64)
	CancelWrite(code uint64)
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
	Open        *protocol.Frame
	Peer        *Peer
	stream      Stream
	input       inputState
	output      outputState
	readStarted bool
}

func startExchange(p *Peer, first *protocol.Frame, stream Stream) *Exchange {
	x := &Exchange{Open: first, Peer: p, stream: stream}
	if first.Header.Flags.IsEOF() {
		x.input = receivedEOF
	}
	return x
}

// ReadData returns subsequent DATA frames, then io.EOF after the application's EOF.
func (x *Exchange) ReadData() (*protocol.Frame, error) {
	x.readStarted = true
	if x.input != receiving {
		return nil, io.EOF
	}
	frame, err := x.stream.ReadData()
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
	if err := x.stream.WriteFrame(f); err != nil {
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
