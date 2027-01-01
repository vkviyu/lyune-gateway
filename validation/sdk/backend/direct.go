package backend

import (
	"context"
	"errors"
	"io"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/sequence"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

type exchangeStream interface {
	io.ReadWriteCloser
	CancelRead(quic.StreamErrorCode)
	CancelWrite(quic.StreamErrorCode)
}

type directStream struct{ exchangeStream }

func openExchange(p *Peer, stream exchangeStream) (*Exchange, error) {
	first, err := sequence.ReadOpen(stream)
	if err != nil {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return nil, err
	}
	return startExchange(p, first, directStream{stream}), nil
}

func (s directStream) ReadData() (*protocol.Frame, error) { return sequence.ReadData(s.exchangeStream) }
func (s directStream) WriteFrame(f *protocol.Frame) error {
	return protocol.WriteFrame(s.exchangeStream, f)
}
func (s directStream) CancelRead(code uint64) {
	s.exchangeStream.CancelRead(quic.StreamErrorCode(code))
}
func (s directStream) CancelWrite(code uint64) {
	s.exchangeStream.CancelWrite(quic.StreamErrorCode(code))
}

// QUIC FIN may arrive after the application EOF. Read it so quic-go can
// retire the stream, rejecting any unexpected trailing bytes.
func (s directStream) FinishRead() {
	if err := sequence.Finish(s); err != nil {
		s.CancelRead(1)
	}
}

func directPeer(conn *quic.Conn) *Peer {
	return NewStreamingPeer(conn.RemoteAddr().String(), func(ctx context.Context, reportRequested bool, produce FrameProducer) (*protocol.Frame, error) {
		stream, err := conn.OpenStreamSync(ctx)
		if err != nil {
			return nil, err
		}
		defer stream.CancelRead(0)
		stop := context.AfterFunc(ctx, func() {
			stream.CancelWrite(1)
			stream.CancelRead(1)
		})
		defer stop()
		err = produce(func(f *protocol.Frame) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return protocol.WriteFrame(stream, f)
		})
		if err != nil {
			stream.CancelWrite(1)
			return nil, err
		}
		if err := stream.Close(); err != nil {
			return nil, err
		}
		if !reportRequested {
			return nil, ctx.Err()
		}
		return readDeliveryReport(stream)
	})
}

// A report occupies the whole return direction. DATA.eof and the QUIC FIN
// can arrive separately, just as they can on a normal response.
func readDeliveryReport(r io.Reader) (*protocol.Frame, error) {
	report, err := sequence.ReadData(r)
	if err != nil {
		return nil, err
	}
	if !report.Header.Flags.IsEOF() {
		return nil, errors.New("incomplete delivery report")
	}
	if err := sequence.Finish(r); err != nil {
		return nil, err
	}
	return report, nil
}
