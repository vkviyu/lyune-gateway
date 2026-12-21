package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func liveWSS(t *testing.T, opts Options) (*Client, *websocket.Conn) {
	t.Helper()
	cfg, peers := wsFixture(t)
	c, err := Dial(t.Context(), cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	peer := takePeer(t, peers)
	t.Cleanup(func() { c.Close("test") })
	return c, peer
}

func readRecord(t *testing.T, p *websocket.Conn) protocol.WSSRecord {
	t.Helper()
	kind, b, err := p.ReadMessage()
	if err != nil || kind != websocket.BinaryMessage {
		t.Fatalf("read record: %d %v", kind, err)
	}
	r, err := protocol.UnmarshalWSSRecord(b)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func sendRecord(t *testing.T, p *websocket.Conn, r protocol.WSSRecord) {
	t.Helper()
	b, err := protocol.MarshalWSSRecord(r)
	if err != nil {
		t.Fatal(err)
	}
	if err = p.WriteMessage(websocket.BinaryMessage, b); err != nil {
		t.Fatal(err)
	}
}
func wsOpen(t *testing.T, dest protocol.DestKind, body []byte, final bool) []byte {
	t.Helper()
	var flags protocol.Flags
	if final {
		flags = protocol.FlagEOF
	}
	f, err := protocol.NewOpen(dest, 1, 2, protocol.ResponseNone, flags, body)
	if err != nil {
		t.Fatal(err)
	}
	data, err := protocol.MarshalFrame(f)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestWSSStoppedUploadPreservesFragmentedResponse(t *testing.T) {
	c, p := liveWSS(t, Options{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	s, err := c.OpenStream(ctx, 1, 2, []byte("first"), StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	first := readRecord(t, p)
	if first.StreamID != 0 || first.FIN {
		t.Fatal(first)
	}
	sendRecord(t, p, protocol.WSSRecord{Type: protocol.WSSStop, Code: 9})
	if ack := readRecord(t, p); ack.Type != protocol.WSSReset || ack.Code != 9 {
		t.Fatal(ack)
	}
	if err := s.End([]byte("late")); !RemoteStreamError(err) {
		t.Fatalf("missing STOP: %v", err)
	}
	b := wsOpen(t, protocol.DestService, []byte("a"), false)
	f, err := protocol.NewData(protocol.FlagEOF, []byte("b"))
	if err != nil {
		t.Fatal(err)
	}
	d, err := protocol.MarshalFrame(f)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range [][]byte{b[:2], b[2:7], append(bytes.Clone(b[7:]), d...)} {
		sendRecord(t, p, protocol.WSSRecord{Type: protocol.WSSStream, Payload: part})
	}
	got, err := s.Recv()
	if err != nil || string(got) != "a" {
		t.Fatal(string(got), err)
	}
	sendRecord(t, p, protocol.WSSRecord{Type: protocol.WSSStream, FIN: true})
	got, err = s.ReadAll(8)
	if err != nil || string(got) != "b" {
		t.Fatal(string(got), err)
	}
}

func TestWSSPushCallbacksAndManualAccept(t *testing.T) {
	for _, manual := range []bool{true, false} {
		t.Run(fmt.Sprint("manual=", manual), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			pushes := make(chan Push, 1)
			opts := Options{}
			if !manual {
				opts.OnPush = func(p Push) { pushes <- p }
			}
			c, peer := liveWSS(t, opts)
			prefixed, err := protocol.BuildTargetList([]uint64{9, 10}, []byte("push"))
			if err != nil {
				t.Fatal(err)
			}
			sendRecord(t, peer, protocol.WSSRecord{Type: protocol.WSSStream, StreamID: 1, Payload: wsOpen(t, protocol.DestMulticast, prefixed, true), FIN: true})
			stream, err := c.AcceptStream(ctx)
			if manual {
				if err != nil {
					t.Fatal(err)
				}
				in, err := OpenPush(stream)
				if err != nil {
					t.Fatal(err)
				}
				payload, err := in.ReadAll(64)
				if err != nil {
					t.Fatal(err)
				}
				pushes <- Push{Dest: in.Dest, Targets: in.Targets, Payload: payload}
				if err = stream.Close(); err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, ErrPushHandlerActive) {
				t.Fatal("two incoming consumers")
			}
			select {
			case m := <-pushes:
				if m.Dest != protocol.DestMulticast || len(m.Targets) != 2 || m.Targets[1] != 10 || string(m.Payload) != "push" {
					t.Fatal(m)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if r := readRecord(t, peer); r.StreamID != 1 || !r.FIN || len(r.Payload) != 0 {
				t.Fatal("missing push FIN")
			}
		})
	}
}

func TestWSSConcurrentCallsAndIndependentCancellation(t *testing.T) {
	c, peer := liveWSS(t, Options{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	canceled, stop := context.WithCancel(ctx)
	defer stop()
	stream, err := c.OpenStream(canceled, 1, 1, nil, StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	head := readRecord(t, peer)
	stop()
	if _, err = stream.Recv(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, kind := range []protocol.WSSRecordType{protocol.WSSStop, protocol.WSSReset} {
		if got := readRecord(t, peer); got.Type != kind || got.StreamID != head.StreamID {
			t.Fatal(got)
		}
	}
	sendRecord(t, peer, protocol.WSSRecord{Type: protocol.WSSStream, StreamID: head.StreamID, FIN: true, Payload: []byte("late")})

	const calls = 160
	done := make(chan error, calls)
	for i := range calls {
		go func() {
			payload := []byte(fmt.Sprintf("request-%d", i))
			got, err := c.Request(ctx, 1, 2, payload)
			if err == nil && !bytes.Equal(got, payload) {
				err = fmt.Errorf("reply %q belongs to another call", got)
			}
			done <- err
		}()
	}
	openings := map[uint64][]byte{}
	var highest uint64
	remaining := calls
	for remaining > 0 {
		r := readRecord(t, peer)
		if r.Type != protocol.WSSStream {
			t.Fatal("unexpected cancel", r)
		}
		if len(r.Payload) > 0 {
			if r.StreamID <= highest {
				t.Fatalf("unordered stream %d after %d", r.StreamID, highest)
			}
			highest = r.StreamID
			openings[r.StreamID] = r.Payload
		}
		if r.FIN {
			body := openings[r.StreamID]
			if len(body) == 0 {
				t.Fatal("missing OPEN")
			}
			sendRecord(t, peer, protocol.WSSRecord{Type: protocol.WSSStream, StreamID: r.StreamID, FIN: true, Payload: body})
			delete(openings, r.StreamID)
			remaining--
		}
	}
	for range calls {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestWSSRemoteResetAndShutdownWakeBlockedReads(t *testing.T) {
	c, p := liveWSS(t, Options{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	s, err := c.RequestStream(ctx, 1, 1, []byte("reset"))
	if err != nil {
		t.Fatal(err)
	}
	id := readRecord(t, p).StreamID
	sendRecord(t, p, protocol.WSSRecord{Type: protocol.WSSReset, StreamID: id, Code: 12})
	_, err = s.Recv()
	var reset *WSSStreamError
	if !errors.As(err, &reset) || !RemoteStreamError(err) || reset.Code != 12 {
		t.Fatalf("reset not reported: %v", err)
	}
	other, err := c.RequestStream(ctx, 1, 1, []byte("pending"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	done := make(chan error, 3)
	go func() { _, err := other.Recv(); done <- err }()
	go func() { _, _, err := c.ReceiveDatagram(ctx); done <- err }()
	go func() { _, err := c.AcceptStream(ctx); done <- err }()
	c.Close("goodbye")
	c.Close("ignored")
	for range 3 {
		select {
		case err := <-done:
			if err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) {
				t.Fatalf("expected closure, got %v", err)
			}
		case <-ctx.Done():
			t.Fatal("stuck I/O")
		}
	}
	if s := c.Status(); s.ConnectionClosedBy != "goodbye" || s.Connected {
		t.Fatalf("%+v", s)
	}
}

func TestWSSRejectsNonBinaryAndMalformedMessages(t *testing.T) {
	for _, x := range []struct {
		kind int
		b    []byte
	}{
		{websocket.TextMessage, []byte("text")},
		{websocket.BinaryMessage, []byte{1}},
		{websocket.BinaryMessage, make([]byte, protocol.WSSMaxPayload+protocol.WSSHeaderSize+1)},
	} {
		c, p := liveWSS(t, Options{})
		// The receiver rejects an excessive announced length before the sender
		// finishes writing. Verify the receiver's cause even on a broken pipe.
		writeErr := p.WriteMessage(x.kind, x.b)
		want := protocol.ErrInvalidWSSRecord
		if len(x.b) > protocol.WSSMaxPayload+protocol.WSSHeaderSize {
			want = websocket.ErrReadLimit
		} else if writeErr != nil {
			t.Fatal(writeErr)
		}
		select {
		case <-c.Closed():
		case <-time.After(2 * time.Second):
			t.Fatal("bad message kept connection alive")
		}
		if !errors.Is(c.CloseCause(), want) {
			t.Fatalf("close cause %v, expected %v (sender: %v)", c.CloseCause(), want, writeErr)
		}
	}
}

func TestWSSControlImmediatelyBeforeClose(t *testing.T) {
	calls := make(chan Control, 1)
	c, p := liveWSS(t, Options{OnControl: func(v Control) { calls <- v }})
	notice, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlRedirect, protocol.ResponseNone, protocol.FlagEOF, []byte("next"))
	if err != nil {
		t.Fatal(err)
	}
	data, err := protocol.MarshalFrame(notice)
	if err != nil {
		t.Fatal(err)
	}
	sendRecord(t, p, protocol.WSSRecord{Type: protocol.WSSStream, StreamID: 1, FIN: true, Payload: data})
	if err = p.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(4003, "redirect"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.Closed():
		if !errors.Is(c.CloseCause(), ErrRedirected) {
			t.Fatal(c.CloseCause())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing close")
	}
	select {
	case got := <-calls:
		if got.Code != protocol.ControlRedirect || string(got.Body) != "next" {
			t.Fatalf("redirect: %v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("dropped a complete notice queued before close")
	}
}

func TestWSSKeepAliveAndPeerTimeout(t *testing.T) {
	cfg, peers := wsFixture(t)
	cfg.KeepAlivePeriod = 100 * time.Millisecond
	c, err := Dial(t.Context(), cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close("test")
	p := takePeer(t, peers)
	alive := make(chan struct{})
	var pings int
	p.SetPingHandler(func(data string) error {
		pings++
		// Respond for longer than the initial read deadline. Then go silent.
		if pings <= 4 {
			return p.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(time.Second))
		}
		if pings == 5 {
			close(alive)
		}
		return nil
	})
	done := make(chan struct{})
	go func() { defer close(done); _, _, _ = p.ReadMessage() }()
	defer func() { _ = p.Close(); <-done }()
	select {
	case <-alive:
	case <-c.Closed():
		t.Fatalf("peer closed during good pongs: %v", c.CloseCause())
	case <-time.After(2 * time.Second):
		t.Fatal("missing WebSocket pings")
	}
	select {
	case <-c.Closed():
		var timeout interface{ Timeout() bool }
		if !errors.As(c.CloseCause(), &timeout) || !timeout.Timeout() {
			t.Fatalf("unexpected peer timeout: %v", c.CloseCause())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("silent peer stayed connected")
	}
}

func TestWSSOneShotRequiresFinalFIN(t *testing.T) {
	c, peer := liveWSS(t, Options{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for _, trailing := range []bool{true, false} {
		result := make(chan error, 1)
		go func() { _, err := c.Ping(ctx, []byte("ping")); result <- err }()
		r := readRecord(t, peer)
		if r.Type != protocol.WSSStream || !r.FIN || len(r.Payload) == 0 {
			t.Fatalf("expected final OPEN and FIN in one record: %+v", r)
		}
		f, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlPong, protocol.ResponseNone, protocol.FlagEOF, []byte("ping"))
		if err != nil {
			t.Fatal(err)
		}
		r.Payload, err = protocol.MarshalFrame(f)
		if err != nil {
			t.Fatal(err)
		}
		r.FIN = false
		sendRecord(t, peer, r)
		r.Payload = nil
		r.FIN = true
		if trailing {
			r.Payload = []byte{1}
		}
		sendRecord(t, peer, r)
		if err := <-result; (err != nil) != trailing {
			t.Fatalf("trailing=%t: %v", trailing, err)
		}
	}
}
