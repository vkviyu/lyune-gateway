package wss

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// No socket or writer: the test controls exactly when queue space returns.
func testConn(t *testing.T) *Conn {
	ctx, cancel := context.WithCancelCause(t.Context())
	t.Cleanup(func() { cancel(net.ErrClosed) })
	return &Conn{ctx: ctx, cancel: cancel, streams: make(map[uint64]*Stream), nextServer: 1, out: make(chan []byte, maxDataRecords+maxControlReserve), incoming: make(chan *Stream, maxStreams), datagrams: make(chan []byte, maxDatagrams)}
}
func open(t *testing.T, c *Conn) *Stream {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	s, err := c.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func pop(t *testing.T, c *Conn) protocol.WSSRecord {
	t.Helper()
	select {
	case b := <-c.out:
		r, err := protocol.UnmarshalWSSRecord(b)
		if err != nil {
			t.Fatal(err)
		}
		return r
	case <-time.After(time.Second):
		t.Fatal("missing outbound record")
		return protocol.WSSRecord{}
	}
}
func TestFirstWriteOrderAndReservationCancellation(t *testing.T) {
	c := testConn(t)
	a, b, d := open(t, c), open(t, c), open(t, c)
	if a.ID() != 0 || b.ID() != 4 || d.ID() != 8 {
		t.Fatal("unexpected client IDs")
	}
	if err := c.dispatch(protocol.WSSRecord{Type: protocol.WSSStream, StreamID: 4}); !errors.Is(err, protocol.ErrInvalidWSSRecord) {
		t.Fatal(err)
	}
	// Only the read direction of d is canceled. Its STOP must wait for
	// the first write, while b (both halves canceled) stays off the wire.
	d.CancelRead(17)
	done := make(chan error, 1)
	go func() { _, err := d.Write([]byte("third")); done <- err }()
	b.CancelRead(1)
	b.CancelWrite(1)
	f, err := protocol.NewOpen(protocol.DestService, 1, 0, protocol.ResponseRequired, 0, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	frame, err := protocol.MarshalFrame(f)
	if err != nil {
		t.Fatal(err)
	}
	for i := range frame {
		if _, err := a.Write(frame[i : i+1]); err != nil {
			t.Fatal(err)
		}
		if got := pop(t, c); got.StreamID != 0 || len(got.Payload) != 1 || got.Payload[0] != frame[i] {
			t.Fatal(got)
		}
		if i+1 < len(frame) {
			c.mu.Lock()
			next := c.firstOpening
			c.mu.Unlock()
			if next != 0 {
				t.Fatalf("advanced to %d after only %d bytes", next, i+1)
			}
		}
	}
	if got := pop(t, c); got.StreamID != 8 || got.Type != protocol.WSSStop || got.Code != 17 {
		t.Fatalf("missing deferred STOP before first write: %+v", got)
	}
	if got := pop(t, c); got.StreamID != 8 || string(got.Payload) != "third" {
		t.Fatal(got)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if c.localCount != 2 {
		t.Fatalf("live: %d", c.localCount)
	}
}

func TestSlowReaderAndUnreliableTrafficAreBounded(t *testing.T) {
	c := testConn(t)
	s := open(t, c)
	if _, err := s.Write([]byte("open")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	pop(t, c)
	pop(t, c)
	for range maxQueuedChunks + 2 {
		if err := c.dispatch(protocol.WSSRecord{Type: protocol.WSSStream, Payload: []byte{1}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Read(make([]byte, 1)); !errors.Is(err, ErrSlowReader) {
		t.Fatalf("unread limit: %v", err)
	}
	if r := pop(t, c); r.Type != protocol.WSSStop || r.StreamID != s.id {
		t.Fatal(r)
	}
	if c.localCount != 0 || c.unread != 0 {
		t.Fatal("receive budget not released")
	}
	for range 300 {
		if err := c.dispatch(protocol.WSSRecord{Type: protocol.WSSEphemeral, Payload: []byte{2, 1, 255}}); err != nil {
			t.Fatal(err)
		}
	}
	if len(c.datagrams) != maxDatagrams {
		t.Fatal("datagram limit")
	}
	if err := c.SendDatagram(make([]byte, maxDatagramBytes+1)); !errors.Is(err, ErrDatagramTooLarge) {
		t.Fatal(err)
	}
	for i := 0; i < maxDataRecords/2; i++ {
		if err := c.SendDatagram([]byte{2, 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.SendDatagram([]byte{2, 1}); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	other := open(t, c)
	if _, err := other.Write([]byte("sibling")); err != nil {
		t.Fatal(err)
	}
}

func TestDeadlinesAndCloseInterruptBlockedOperations(t *testing.T) {
	c := testConn(t)
	s := open(t, c)
	start := make(chan struct{})
	done := make(chan error, 2)
	go func() { close(start); _, err := s.Read(make([]byte, 1)); done <- err }()
	<-start
	if err := s.SetDeadline(time.Now().Add(15 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte{1}); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal(err)
	}
	if err := s.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	for range maxDataRecords {
		if _, err := s.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
	}
	go func() { _, err := s.Write([]byte{2}); done <- err }()
	go func() { _, err := s.Read(make([]byte, 1)); done <- err }()
	c.cancel(net.ErrClosed)
	for range 2 {
		select {
		case err := <-done:
			if !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("I/O did not wake")
		}
	}
}
func TestStreamCreditAndPushIDs(t *testing.T) {
	c := testConn(t)
	for range maxStreams {
		open(t, c)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer cancel()
	if _, err := c.Open(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	c.streams[0].CancelWrite(1)
	if s := open(t, c); s.id != maxStreams*4 {
		t.Fatal(s.id)
	}
	if err := c.dispatch(protocol.WSSRecord{Type: protocol.WSSStream, StreamID: 5}); !errors.Is(err, protocol.ErrInvalidWSSRecord) {
		t.Fatal("future push")
	}
	rec := protocol.WSSRecord{Type: protocol.WSSStream, StreamID: 1, Payload: []byte("hello"), FIN: true}
	if err := c.dispatch(rec); err != nil {
		t.Fatal(err)
	}
	push, err := c.Accept(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(push)
	if err != nil || string(got) != "hello" {
		t.Fatal(string(got), err)
	}
	if _, err := push.Write([]byte("not a FIN")); err == nil {
		t.Fatal("push accepted a nonempty reply")
	}
	if err := push.Close(); err != nil {
		t.Fatal(err)
	}
	if r := pop(t, c); r.StreamID != 1 || !r.FIN || len(r.Payload) != 0 {
		t.Fatal(r)
	}
	if err := c.dispatch(rec); err != nil || len(c.incoming) != 0 {
		t.Fatal("reused server stream")
	}
}

func TestReadAndWriteDeadlinesAreIndependent(t *testing.T) {
	c := testConn(t)
	s := open(t, c)
	past := time.Now().Add(-time.Second)
	if err := s.SetReadDeadline(past); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal(err)
	}
	if _, err := s.Write(make([]byte, protocol.OpenHeaderSize)); err != nil {
		t.Fatal(err)
	}
	if err := s.SetWriteDeadline(past); err != nil {
		t.Fatal(err)
	}
	if err := s.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := c.dispatch(protocol.WSSRecord{Type: protocol.WSSStream, StreamID: s.id, Payload: []byte("ok"), FIN: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal(err)
	}
	got, err := io.ReadAll(s)
	if err != nil || string(got) != "ok" {
		t.Fatal(string(got), err)
	}
	if err := s.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if len(c.streams) != 0 {
		t.Fatal("stream not released after deadlines were cleared")
	}
}
