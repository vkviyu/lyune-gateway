package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestDuplexEarlyResponseAndLargeUpload(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got := make(chan []byte, 1)
	conn := dialBackend(t, ctx, func(ctx context.Context, x *backend.Exchange) error {
		if err := x.Respond([]byte("first"), false); err != nil {
			return err
		}
		f, err := x.ReadData()
		if err != nil {
			return err
		}
		if err := x.Respond(f.Body, true); err != nil {
			return err
		}
		var tail []byte
		for {
			f, err = x.ReadData()
			if err == io.EOF {
				got <- tail
				return nil
			}
			if err != nil {
				return err
			}
			tail = append(tail, f.Body...)
		}
	})
	c := New(conn, "loopback", "localhost", Options{})
	s, err := c.OpenStream(ctx, 2, 3, []byte("start"), StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	f, err := s.RecvFrame()
	if err != nil || string(f.Body) != "first" || f.Header.Type != protocol.FrameOpen || f.Header.Flags.IsEOF() {
		t.Fatalf("first: %v, %v", f, err)
	}
	if err := s.Send([]byte("second")); err != nil {
		t.Fatal(err)
	}
	data, err := s.Recv()
	if err != nil || string(data) != "second" {
		t.Fatalf("reply: %q, %v", data, err)
	}
	if _, err := s.Recv(); err != io.EOF {
		t.Fatal(err)
	}
	large := bytes.Repeat([]byte("end"), 120000)
	n, err := s.Write(large)
	if err != nil || n != len(large) {
		t.Fatalf("upload: %d %v", n, err)
	}
	if err := s.End([]byte("!")); err != nil {
		t.Fatal(err)
	}
	if err := s.CloseSend(); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("second FIN: %v", err)
	}
	select {
	case actual := <-got:
		if !bytes.Equal(actual, append(large, '!')) {
			t.Fatal("truncated upload after response FIN")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestStreamingBodyLimitAndCancellationDoNotCloseSiblings(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("stream"), 75000)
	conn := dialBackend(t, ctx, func(ctx context.Context, x *backend.Exchange) error {
		switch x.Open.Header.RouteKey {
		case 1:
			return x.RespondFrom(bytes.NewReader(payload))
		case 2:
			if err := x.Respond([]byte("waiting"), false); err != nil {
				return err
			}
			_, err := x.ReadData()
			return err
		case 3:
			if err := x.Peer.PushFrom(ctx, []uint64{7}, bytes.NewReader(payload)); err != nil {
				return err
			}
		}
		return x.Respond([]byte("ok"), true)
	})
	pushes := make(chan []byte, 1)
	c := New(conn, "loopback", "localhost", Options{MaxMessageBytes: 16, OnPushStream: func(p *PushStream) error {
		var dst bytes.Buffer
		if p.Dest != protocol.DestPeer || len(p.Targets) != 1 || p.Targets[0] != 7 {
			return errors.New("wrong push destination")
		}
		if _, err := p.WriteTo(&dst); err != nil {
			return err
		}
		pushes <- dst.Bytes()
		return nil
	}})
	if got, err := c.Request(ctx, 1, 1, nil); !errors.Is(err, protocol.ErrMessageTooLarge) || got != nil {
		t.Fatalf("limit: %d, %v", len(got), err)
	}
	var dst bytes.Buffer
	n, err := c.RequestTo(ctx, 1, 1, nil, &dst)
	if err != nil || int(n) != len(payload) || !bytes.Equal(dst.Bytes(), payload) {
		t.Fatalf("stream copy: %d, %v", n, err)
	}
	pending, stop := context.WithCancel(ctx)
	defer stop()
	s, err := c.OpenStream(pending, 1, 2, nil, StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = s.Recv(); err != nil {
		t.Fatal(err)
	}
	wait := make(chan error, 1)
	go func() { _, err := s.Recv(); wait <- err }()
	stop()
	select {
	case err := <-wait:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if reply, err := c.Request(ctx, 1, 3, nil); err != nil || string(reply) != "ok" {
		t.Fatalf("sibling: %v %q", err, reply)
	}
	select {
	case body := <-pushes:
		if !bytes.Equal(payload, body) {
			t.Fatal("truncated streaming push")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestOpenPushReadsMulticastAndRejectsTruncation(t *testing.T) {
	body, err := protocol.BuildTargetList([]uint64{3, 4}, []byte("start"))
	if err != nil {
		t.Fatal(err)
	}
	f, _ := protocol.NewOpen(protocol.DestMulticast, 0, 0, protocol.ResponseNone, 0, body)
	var wire bytes.Buffer
	if err := protocol.WriteFrame(&wire, f); err != nil {
		t.Fatal(err)
	}
	p, err := OpenPush(&wire)
	if err != nil {
		t.Fatal(err)
	}
	if p.Dest != protocol.DestMulticast || len(p.Targets) != 2 || p.Targets[1] != 4 {
		t.Fatal("multicast target prefix")
	}
	if b, err := p.Recv(); err != nil || string(b) != "start" {
		t.Fatalf("first: %q %v", b, err)
	}
	if _, err := p.Recv(); err != io.ErrUnexpectedEOF {
		t.Fatalf("missing DATA: %v", err)
	}
}

func TestStreamingReaderUploadAndBoundedReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("example"), 30000)
	conn := dialBackend(t, ctx, func(_ context.Context, x *backend.Exchange) error {
		body, err := x.ReadAll(len(payload) + 1)
		if err != nil {
			return err
		}
		return x.RespondBytes(body)
	})
	c := New(conn, "loopback", "localhost", Options{})
	s, err := c.OpenStream(ctx, 1, 2, []byte("!"), StreamOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SendFrom(bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	got, err := s.ReadAll(len(payload) + 1)
	if err != nil || !bytes.Equal(got, append([]byte("!"), payload...)) {
		t.Fatalf("round trip: got %d %v", len(got), err)
	}
}

func TestGatewayNoticesNeverReachApplicationPushHandlers(t *testing.T) {
	var notices int
	c := Client{onControl: func(m Control) {
		if m.Code != protocol.ControlKickOff || string(m.Body) != "notice" {
			t.Fatalf("bad notice %+v", m)
		}
		notices++
	}, onPushStream: func(*PushStream) error { t.Fatal("unexpected push"); return nil }}
	f, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlKickOff, protocol.ResponseNone, protocol.FlagEOF, []byte("notice"))
	if err != nil {
		t.Fatal(err)
	}
	data, err := protocol.MarshalFrame(f)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := c.consumeIncoming(bytes.NewReader(data)); !done || err != nil || notices != 1 {
		t.Fatalf("notice: %v %v", done, err)
	}
	if done, err := c.consumeIncoming(bytes.NewReader(append(data, 1))); done || err == nil || notices != 1 {
		t.Fatal("accepted trailing data")
	}
}
