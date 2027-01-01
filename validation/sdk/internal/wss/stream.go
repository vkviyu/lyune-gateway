package wss

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	maxQueuedChunks    = 128
	maxUnreadPerStream = 1 << 20
	maxUnreadPerConn   = 8 << 20
)

// StreamError describes a canceled direction, not a connection failure.
type StreamError struct {
	ID     uint64
	Code   uint32
	Remote bool
}

func (e *StreamError) Error() string {
	return fmt.Sprintf("WSS stream %d canceled (code %d, remote=%t)", e.ID, e.Code, e.Remote)
}

// A notifier is only used under Conn.mu. A state change wakes all current
// waiters without leaving a channel or a timer behind for idle streams.
type notifier chan struct{}

func (n *notifier) wait() <-chan struct{} {
	if *n == nil {
		*n = make(chan struct{})
	}
	return *n
}
func (n *notifier) wake() {
	if *n != nil {
		close(*n)
		*n = nil
	}
}

// Stream is a byte stream with independent read and write lifetimes. All
// mutable state is protected by its connection's mutex.
type Stream struct {
	c                           *Conn
	id                          uint64
	ctx                         context.Context
	end                         context.CancelCauseFunc
	started                     bool
	chunks                      [][]byte
	unread                      int
	readErr, writeErr           error
	readDeadline, writeDeadline time.Time
	changed                     notifier
}

func (c *Conn) newStreamLocked(id uint64) *Stream {
	ctx, end := context.WithCancelCause(c.ctx)
	s := &Stream{c: c, id: id, ctx: ctx, end: end, started: id&1 == 1}
	c.streams[id] = s
	return s
}

func (s *Stream) ID() uint64               { return s.id }
func (s *Stream) Context() context.Context { return s.ctx }
func (s *Stream) SetDeadline(t time.Time) error {
	s.c.mu.Lock()
	s.readDeadline, s.writeDeadline = t, t
	s.changed.wake()
	s.c.mu.Unlock()
	return nil
}

func (s *Stream) SetReadDeadline(t time.Time) error {
	s.c.mu.Lock()
	s.readDeadline = t
	s.changed.wake()
	s.c.mu.Unlock()
	return nil
}

func (s *Stream) SetWriteDeadline(t time.Time) error {
	s.c.mu.Lock()
	s.writeDeadline = t
	s.changed.wake()
	s.c.mu.Unlock()
	return nil
}

// Called with the lock held. Always recheck state after a wakeup, including
// changes to an already running deadline.
func (s *Stream) waitLocked(deadline time.Time, space <-chan struct{}) {
	changed := s.changed.wait()
	s.c.mu.Unlock()
	defer s.c.mu.Lock()
	var timeout <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-s.c.ctx.Done():
	case <-changed:
	case <-space:
	case <-timeout:
	}
}

func expired(deadline time.Time) bool {
	return !deadline.IsZero() && !time.Now().Before(deadline)
}

func (s *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	for {
		if expired(s.readDeadline) {
			return 0, os.ErrDeadlineExceeded
		}
		if len(s.chunks) > 0 {
			n := copy(p, s.chunks[0])
			s.unread -= n
			s.c.unread -= n
			s.chunks[0] = s.chunks[0][n:]
			if len(s.chunks[0]) == 0 {
				s.chunks[0] = nil
				s.chunks = s.chunks[1:]
			}
			s.retireLocked()
			return n, nil
		}
		if s.readErr != nil {
			return 0, s.readErr
		}
		// Deliver buffered data and its terminal FIN before a simultaneous
		// connection close, e.g. a final gateway notice.
		if err := context.Cause(s.c.ctx); err != nil {
			return 0, err
		}
		s.waitLocked(s.readDeadline, nil)
	}
}

func (s *Stream) Write(data []byte) (int, error) {
	if s.id&1 != 0 && len(data) > 0 {
		return 0, errors.New("push stream only accepts an empty FIN")
	}
	n := 0
	for n < len(data) {
		size := min(len(data)-n, protocol.WSSMaxPayload)
		if err := s.send(data[n:n+size], false); err != nil {
			return n, err
		}
		n += size
	}
	return n, nil
}

// WriteFinal sends a complete final application frame and its FIN as one
// record, avoiding a second WebSocket message for a one-shot exchange.
func (s *Stream) WriteFinal(frame []byte) error {
	if s.id&1 != 0 {
		return errors.New("cannot upload on a push stream")
	}
	return s.send(frame, true)
}

// Close finishes only the upload. The peer can still return a response.
func (s *Stream) Close() error { return s.send(nil, true) }

func (s *Stream) send(data []byte, fin bool) error {
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		if s.writeErr != nil {
			return s.writeErr
		}
		if err := context.Cause(c.ctx); err != nil {
			return err
		}
		if expired(s.writeDeadline) {
			return os.ErrDeadlineExceeded
		}
		// Only the initial OPEN is ordered. Subsequent DATA and push
		// acknowledgements can always make independent progress.
		if (s.id&1 == 1 || s.id <= c.firstOpening) && len(c.out) < maxDataRecords {
			break
		}
		s.waitLocked(s.writeDeadline, c.space.wait())
	}
	// CancelRead on a reservation is local until the upload actually starts.
	if stop, ok := s.readErr.(*StreamError); !s.started && ok {
		if err := c.controlLocked(protocol.WSSStop, s.id, stop.Code); err != nil {
			return err
		}
	}
	if err := c.enqueueLocked(protocol.WSSRecord{Type: protocol.WSSStream, StreamID: s.id, FIN: fin, Payload: data}); err != nil {
		return err
	}
	s.started = true
	if s.id == c.firstOpening && c.opening.add(data) {
		c.advanceLocked()
	}
	if fin {
		s.endWriteLocked(io.ErrClosedPipe)
	}
	return nil
}

// The gateway claims an ID only after parsing a complete OPEN. Count bytes
// across fragmented low-level writes without retaining or decoding the body.
// At most one partially written client OPEN exists on a WSS connection.
type openProgress struct {
	prefix [protocol.DataHeaderSize]byte
	n      int
}

func (p *openProgress) add(data []byte) bool {
	if p.n < len(p.prefix) {
		copy(p.prefix[p.n:], data)
	}
	p.n += len(data)
	return p.n >= len(p.prefix) && p.n >= protocol.OpenHeaderSize+int(binary.BigEndian.Uint16(p.prefix[2:]))
}

// The usual next reservation is adjacent. Skip any number of canceled
// reservations in time bounded by live streams, not the lifetime ID counter.
func (c *Conn) advanceLocked() {
	c.opening = openProgress{}
	next := c.firstOpening + 4
	if next < c.nextClient && c.streams[next] == nil {
		next = c.nextClient
		for id := range c.streams {
			if id&1 == 0 && id > c.firstOpening && id < next {
				next = id
			}
		}
	}
	c.firstOpening = next
	c.space.wake()
}

func (s *Stream) CancelRead(code uint32) {
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.readErr != nil && s.unread == 0 {
		return
	}
	if s.started && s.readErr == nil {
		_ = c.controlLocked(protocol.WSSStop, s.id, code)
	}
	s.endReadLocked(&StreamError{ID: s.id, Code: code})
}

func (s *Stream) CancelWrite(code uint32) {
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.writeErr != nil {
		return
	}
	err := &StreamError{ID: s.id, Code: code}
	if s.started {
		_ = c.controlLocked(protocol.WSSReset, s.id, code)
	}
	if s.id&1 == 0 && s.id >= c.firstOpening {
		// A request with no complete OPEN cannot produce a response.
		s.endReadLocked(err)
	}
	s.endWriteLocked(err)
}

func (s *Stream) receiveLocked(r protocol.WSSRecord) error {
	if s.readErr != nil {
		if s.readErr == io.EOF {
			return fmt.Errorf("%w: data after FIN", protocol.ErrInvalidWSSRecord)
		}
		return nil
	}
	if n := len(r.Payload); n != 0 {
		if len(s.chunks) >= maxQueuedChunks || n > maxUnreadPerStream-s.unread || n > maxUnreadPerConn-s.c.unread {
			s.endReadLocked(ErrSlowReader)
			return s.c.controlLocked(protocol.WSSStop, s.id, 1)
		}
		s.chunks = append(s.chunks, r.Payload)
		s.unread += n
		s.c.unread += n
	}
	if r.FIN {
		s.readErr = io.EOF
	}
	s.changed.wake()
	s.retireLocked()
	return nil
}

func (s *Stream) endReadLocked(err error) {
	s.c.unread -= s.unread
	s.chunks = nil
	s.unread = 0
	s.readErr = err
	s.changed.wake()
	s.retireLocked()
}

func (s *Stream) endWriteLocked(err error) {
	s.writeErr = err
	if s.id == s.c.firstOpening {
		s.c.advanceLocked()
	}
	s.end(err)
	s.changed.wake()
	s.retireLocked()
}

func (s *Stream) retireLocked() {
	c := s.c
	if s.writeErr == nil || s.readErr == nil || s.unread != 0 || c.streams[s.id] != s {
		return
	}
	delete(c.streams, s.id)
	if s.id&1 == 0 {
		c.localCount--
	} else {
		c.peerCount--
	}
	c.space.wake()
}
