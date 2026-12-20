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
	var trailing [1]byte
	if n, err := s.Read(trailing[:]); n != 0 || err != io.EOF {
		s.CancelRead(1)
	}
}

func directPeer(conn *quic.Conn) *Peer {
	return NewPeer(conn.RemoteAddr().String(), func(ctx context.Context, frames []*protocol.Frame) (*protocol.Frame, error) {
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
		for _, f := range frames {
			if err := protocol.WriteFrame(stream, f); err != nil {
				stream.CancelWrite(1)
				return nil, err
			}
		}
		if err := stream.Close(); err != nil {
			return nil, err
		}
		if frames[0].Header.Flags&protocol.FlagReport == 0 {
			return nil, ctx.Err()
		}
		report, err := sequence.ReadData(stream)
		if err != nil {
			return nil, err
		}
		if !report.Header.Flags.IsEOF() {
			return nil, errors.New("incomplete delivery report")
		}
		return report, nil
	})
}
