package client

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// A delayed QUIC FIN must release backend stream credit even if the final
// application frame was read before FIN arrived.
func TestBackendReleasesCompletedUploads(t *testing.T) {
	listener, addr, roots := startLoopbackQUICServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan struct{})
	defer func() { cancel(); <-done }()
	go func() {
		defer close(done)
		conn, err := listener.Accept(ctx)
		if err != nil {
			return
		}
		backend.ServeConn(ctx, conn, func(_ context.Context, x *backend.Exchange) error {
			return x.Respond(nil, true)
		})
	}()
	conn, err := DialConn(ctx, DialConfig{Address: addr, ServerName: "localhost", RootCAs: roots})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseWithError(0, "test done")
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
