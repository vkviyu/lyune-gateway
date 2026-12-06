package backend

import (
	"context"
	"errors"
	"io"
	"log"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Exchange has independent request and response halves. The handler may use one
// reader and one writer concurrently, and must join both before returning.
// Open is the already-decoded request header and first chunk. Treat it as read-only.
type Exchange struct {
	Open                          *protocol.Frame
	Peer                          *Peer
	stream                        *quic.Stream
	readDone, sentOpen, writeDone bool
}

// ReadData returns subsequent DATA frames, then io.EOF after the application's EOF.
func (x *Exchange) ReadData() (*protocol.Frame, error) {
	if x.readDone {
		return nil, io.EOF
	}
	f, err := protocol.ReadFrame(x.stream)
	if err == io.EOF {
		return nil, io.ErrUnexpectedEOF
	}
	if err != nil {
		return nil, err
	}
	if f.Header.Type != protocol.FrameData {
		return nil, errors.New("expected DATA after OPEN")
	}
	x.readDone = f.Header.Flags.IsEOF()
	return f, nil
}

// StopReading sends STOP_SENDING for an unfinished upload; the response remains writable.
func (x *Exchange) StopReading() {
	if !x.readDone {
		x.stream.CancelRead(0)
		x.readDone = true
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
	if x.sentOpen {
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
	if x.writeDone {
		return io.ErrClosedPipe
	}
	expected := protocol.FrameOpen
	if x.sentOpen {
		expected = protocol.FrameData
	}
	if f == nil || f.Header.Type != expected {
		return errors.New("expected response OPEN followed by DATA")
	}
	if err := protocol.WriteFrame(x.stream, f); err != nil {
		x.stream.CancelWrite(1)
		x.writeDone = true
		return err
	}
	x.sentOpen = true
	if f.Header.Flags.IsEOF() {
		x.writeDone = true
		return x.stream.Close()
	}
	return nil
}

func serveStream(ctx context.Context, p *Peer, stream *quic.Stream, handle Handler) {
	first, err := protocol.ReadFrame(stream)
	if err != nil || first.Header.Type != protocol.FrameOpen {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return
	}
	x := &Exchange{Open: first, Peer: p, stream: stream, readDone: first.Header.Flags.IsEOF()}
	err = handle(ctx, x)
	if err == nil && first.Header.Response == protocol.ResponseRequired && !x.writeDone {
		err = errors.New("handler returned without a final response")
	}
	if err != nil {
		log.Printf("backend exchange from %s group=%d route=%d: %v", p.RemoteAddr(), first.Header.Group, first.Header.RouteKey, err)
		if !x.writeDone && first.Header.Response == protocol.ResponseRequired {
			if x.sentOpen {
				stream.CancelWrite(1)
			} else {
				f, _ := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlGatewayError, protocol.ResponseNone, protocol.FlagEOF, []byte("backend handler failed"))
				_ = x.WriteFrame(f)
			}
		}
	}
	if first.Header.Response == protocol.ResponseNone {
		_ = stream.Close()
	}
	x.finishReading()
}

// QUIC's FIN can arrive after the frame carrying FlagEOF. Consume it after
// sending the response so quic-go can retire this stream and grant new credit.
func (x *Exchange) finishReading() {
	if !x.readDone {
		x.StopReading()
		return
	}
	var trailing [1]byte
	if n, err := x.stream.Read(trailing[:]); n != 0 || err != io.EOF {
		x.stream.CancelRead(1)
	}
}
