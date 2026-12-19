package client

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Connect the two SDK endpoints over loopback with an ephemeral certificate.
// The client plays the gateway role on this backend connection.
func dialBackend(t *testing.T, ctx context.Context, handler backend.Handler) *quic.Conn {
	t.Helper()
	listener, addr, roots := startLoopbackQUICServer(t)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); <-done })
	go func() {
		defer close(done)
		conn, err := listener.Accept(ctx)
		if err != nil {
			return
		}
		backend.ServeConn(ctx, conn, handler)
	}()
	conn, err := DialConn(ctx, DialConfig{Address: addr, ServerName: "localhost", RootCAs: roots})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "test done") })
	return conn
}

// A delayed QUIC FIN must release backend stream credit even if the final
// application frame was read before FIN arrived.
func TestBackendReleasesCompletedUploads(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn := dialBackend(t, ctx, func(_ context.Context, x *backend.Exchange) error {
		return x.Respond(nil, true)
	})
	open, err := protocol.NewOpen(protocol.DestService, 1, 0, protocol.ResponseRequired, protocol.FlagEOF, nil)
	if err != nil {
		t.Fatal(err)
	}
	// quic-go's default limit is 100. Use one connection with more sequential requests.
	for i := 0; i < 120; i++ {
		stream, err := conn.OpenStreamSync(ctx)
		if err != nil {
			t.Fatalf("open stream %d: %v", i, err)
		}
		deadline, _ := ctx.Deadline()
		if err := stream.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		if err := protocol.WriteFrame(stream, open); err != nil {
			t.Fatal(err)
		}
		response, err := protocol.ReadFrame(stream)
		if err != nil || !response.Header.Flags.IsEOF() {
			t.Fatalf("response %d: %v (%v)", i, response, err)
		}
		var extra [1]byte
		if n, err := stream.Read(extra[:]); n != 0 || err != io.EOF {
			t.Fatalf("response FIN %d: %d, %v", i, n, err)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("upload FIN %d: %v", i, err)
		}
	}
}

func TestPeerPushAndStreamingOnSharedConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	targets := []uint64{2, 3, 1<<63 + 5}
	payload := []byte{0, 1, 255, 0, 2}
	conn := dialBackend(t, ctx, func(ctx context.Context, x *backend.Exchange) error {
		switch x.Open.Header.RouteKey {
		case 1:
			if err := x.Respond([]byte("one"), false); err != nil {
				return err
			}
			if err := x.Peer.Push(ctx, targets, payload); err != nil {
				return err
			}
			return x.Respond([]byte("two"), true)
		case 2:
			return errors.New("internal details")
		default:
			return nil
		}
	})
	pushes := make(chan Push, 1)
	pushErr := make(chan error, 1)
	client := New(conn, "loopback", "localhost", Options{
		OnPush:  func(push Push) { pushes <- push },
		OnError: func(err error) { pushErr <- err },
	})
	body, err := client.Request(ctx, 7, 1, nil)
	if err != nil || string(body) != "onetwo" {
		t.Fatalf("streamed response: %q, %v", body, err)
	}
	select {
	case push := <-pushes:
		if !slices.Equal(targets, push.Targets) || !bytes.Equal(payload, push.Payload) {
			t.Fatalf("push changed: %+v", push)
		}
	case err := <-pushErr:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = client.Request(ctx, 7, 2, nil)
	var rejected *GatewayError
	if !errors.As(err, &rejected) || rejected.Reason != "backend handler failed" {
		t.Fatalf("unexpected rejection: %v", err)
	}
	if err := client.SendNoResponse(ctx, 7, 3, nil); err != nil {
		t.Fatalf("sibling failed after rejection: %v", err)
	}
}
