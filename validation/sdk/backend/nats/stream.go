package natsbackend

import (
	"context"
	"io"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// The NATS subscription dispatcher must never wait for a slow handler.
// All buffered frames count against the shared byte and message limits.
type stream struct {
	server               *server
	ctx                  context.Context
	cancel               context.CancelCauseFunc
	reply, target        string
	input                chan *protocol.Frame
	timer                *time.Timer
	receivedEOF, stopped bool // protected by server.mu
}

// A nil frame carries a transport FIN before application EOF. It consumes
// one queue slot and must be reported as truncation to a DATA reader.
func sizeOf(f *protocol.Frame) int {
	if f == nil {
		return 0
	}
	return protocol.DataHeaderSize + len(f.Body)
}

func (x *stream) enqueue(f *protocol.Frame) bool {
	s := x.server
	s.mu.Lock()
	defer s.mu.Unlock()
	if x.ctx.Err() != nil || x.stopped || s.streams[x.target] != x {
		return true
	}
	size := sizeOf(f)
	if x.receivedEOF || s.pending >= s.cfg.MaxPendingMessages || size > s.cfg.MaxPendingBytes-s.bytes {
		return false
	}
	select {
	case x.input <- f:
		s.pending++
		s.bytes += size
		x.receivedEOF = f == nil || f.Header.Flags.IsEOF()
		x.timer.Reset(s.cfg.IdleTimeout)
		return true
	default:
		return false
	}
}

func (x *stream) ReadData() (*protocol.Frame, error) {
	if err := context.Cause(x.ctx); err != nil {
		return nil, err
	}
	select {
	case <-x.ctx.Done():
		return nil, context.Cause(x.ctx)
	case f := <-x.input:
		s := x.server
		s.mu.Lock()
		s.pending--
		s.bytes -= sizeOf(f)
		s.mu.Unlock()
		if f == nil {
			return nil, io.ErrUnexpectedEOF
		}
		return f, nil
	}
}

func (x *stream) WriteFrame(f *protocol.Frame) error {
	if err := context.Cause(x.ctx); err != nil {
		return err
	}
	data, err := protocol.MarshalFrame(f)
	if err != nil {
		return err
	}
	if err := x.server.nc.Publish(x.reply, data); err != nil {
		return err
	}
	x.timer.Reset(x.server.cfg.IdleTimeout)
	return nil
}

// A DATA message already has its own EOF bit. Core NATS has no trailing FIN.
func (x *stream) FinishRead()  {}
func (x *stream) Close() error { return nil }

func (x *stream) CancelRead(_ uint64) {
	x.server.mu.Lock()
	x.stopped = true
	x.server.mu.Unlock()
	if x.ctx.Err() == nil {
		_ = x.server.nc.Publish(x.reply+".stop", nil)
	}
}

func (x *stream) CancelWrite(_ uint64) { x.abort(io.ErrClosedPipe) }

func (x *stream) abort(err error) {
	if x.ctx.Err() != nil {
		return
	}
	x.cancel(err)
	_ = x.server.nc.Publish(x.reply+".reset", nil)
}

func (x *stream) finish() {
	s := x.server
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.streams, x.target)
	x.cancel(nil)
	x.timer.Stop()
	for len(x.input) > 0 {
		f := <-x.input
		s.pending--
		s.bytes -= sizeOf(f)
	}
}
