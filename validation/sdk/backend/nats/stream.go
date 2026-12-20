package natsbackend

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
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
	deadline             time.Time // protected by server.mu
	receivedEOF, stopped bool      // protected by server.mu
}

// Reserve the slot and handler together. The reader, writer and timer can only
// observe a stream after it has been registered with this session.
func (s *server) admit(route Route, reply string, eof bool) *stream {
	target := s.inbox + token()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.ctx.Err() != nil || len(s.streams) >= s.cfg.MaxInFlight {
		return nil
	}
	ctx, cancel := context.WithCancelCause(context.WithValue(s.ctx, routeKey{}, route))
	x := &stream{server: s, ctx: ctx, cancel: cancel, reply: reply, target: target, receivedEOF: eof}
	if !eof {
		x.input = make(chan *protocol.Frame, s.cfg.MaxBufferedFrames)
	}
	x.deadline = time.Now().Add(s.cfg.IdleTimeout)
	x.timer = time.AfterFunc(s.cfg.IdleTimeout, x.expire)
	s.streams[target] = x
	s.handlers.Add(1)
	return x
}

func (x *stream) serve(addr gatewayAddress, first *protocol.Frame) {
	s := x.server
	defer x.finish()
	if x.ctx.Err() != nil {
		return
	}
	// A single-frame one-way request needs neither an upload nor cancellation.
	if !first.Header.Flags.IsEOF() || first.Header.Response == protocol.ResponseRequired {
		if err := s.nc.PublishRequest(x.reply, x.target, nil); err != nil {
			return
		}
	}
	backend.ServeExchange(x.ctx, s.peer(addr), first, x, s.handle)
}

func (x *stream) receive(reply string, data []byte) {
	if len(data) == 0 && reply == "" {
		x.server.mu.Lock()
		x.cancel(context.Canceled)
		x.server.mu.Unlock()
		return
	}
	if reply != x.reply {
		return
	}
	if len(data) == 0 {
		if !x.enqueue(nil) {
			x.abort(errors.New("invalid or over-limit FIN"))
		}
		return
	}
	f, err := protocol.UnmarshalFrame(data)
	if err != nil || f.Header.Type != protocol.FrameData || !x.enqueue(f) {
		x.abort(errors.New("invalid or over-limit DATA"))
	}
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
		x.deadline = time.Now().Add(s.cfg.IdleTimeout)
		return true
	default:
		return false
	}
}

// releaseFrame is called under s.mu on both delivery and cancellation.
func (s *server) releaseFrame(f *protocol.Frame) {
	s.pending--
	s.bytes -= sizeOf(f)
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
		s.releaseFrame(f)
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
	x.server.mu.Lock()
	x.deadline = time.Now().Add(x.server.cfg.IdleTimeout)
	x.server.mu.Unlock()
	return nil
}

// A DATA message already has its own EOF bit. Core NATS has no trailing FIN.
func (x *stream) FinishRead()  {}
func (x *stream) Close() error { return nil }

func (x *stream) CancelRead(_ uint64) {
	x.server.mu.Lock()
	send := !x.stopped && x.ctx.Err() == nil
	x.stopped = true
	x.server.mu.Unlock()
	if send {
		_ = x.server.nc.Publish(x.reply+".stop", nil)
	}
}

func (x *stream) CancelWrite(_ uint64) { x.abort(io.ErrClosedPipe) }

// Refreshing a deadline cannot retract an already scheduled timer callback.
// Recheck it under the same lock as enqueue and finish. Only the winning
// cancellation may publish RESET, always after releasing the lock.
func (x *stream) expire() {
	x.abort(context.DeadlineExceeded)
}

func (x *stream) abort(err error) {
	s := x.server
	s.mu.Lock()
	if x.ctx.Err() != nil {
		s.mu.Unlock()
		return
	}
	if err == context.DeadlineExceeded {
		if remaining := time.Until(x.deadline); remaining > 0 {
			x.timer.Reset(remaining)
			s.mu.Unlock()
			return
		}
	}
	x.cancel(err)
	s.mu.Unlock()
	_ = s.nc.Publish(x.reply+".reset", nil)
}

func (x *stream) finish() {
	s := x.server
	defer s.handlers.Done()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.streams, x.target)
	x.cancel(nil)
	x.timer.Stop()
	for len(x.input) > 0 {
		s.releaseFrame(<-x.input)
	}
}
