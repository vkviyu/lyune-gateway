package client

import (
	"context"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/wss"
)

func TestRetryAfterWSSWins(t *testing.T) {
	for _, abandoned := range []bool{false, true} {
		name := "wait"
		if abandoned {
			name = "discard"
		}
		t.Run(name, func(t *testing.T) {
			cfg, peers := wsFixture(t)
			cfg.Address = udpSink(t)
			cfg.QUICAttemptTimeout = 40 * time.Millisecond
			cfg.Timeout = 500 * time.Millisecond
			ctx, cancel := context.WithCancel(t.Context())
			c, pending, err := DialWithQUICRetry(ctx, cfg, Options{})
			cancel() // Both delivered objects have their own lifetimes now.
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close("done")
			if c.Transport() != TransportWSS || c.Status().FallbackReason == "" || pending == nil {
				t.Fatal("expected a usable WSS connection and an independent pending QUIC handshake")
			}
			defer pending.Close()
			takePeer(t, peers)
			want := context.DeadlineExceeded
			if abandoned {
				pending.Close()
				want = context.Canceled
			}
			if _, err := pending.Wait(t.Context(), Options{}); !errors.Is(err, want) {
				t.Fatalf("retry: %v, want %v", err, want)
			}
			if !c.Status().Connected || len(peers) != 0 {
				t.Fatal("retry affected WSS or opened an additional WebSocket")
			}
		})
	}
}

func TestRetryQUICWinsDuringStalledUpgrade(t *testing.T) {
	server, dest, roots := startLoopbackQUICServer(t)
	// TCP can be established, but TLS will never complete.
	stall, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer stall.Close()
	endpoint, err := wss.ParseEndpoint("wss://"+stall.Addr().String(), "", "localhost")
	if err != nil {
		t.Fatal(err)
	}
	cfg := DialConfig{Address: dest, ServerName: "localhost", RootCAs: roots}.withDefaults()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	c, retry, err := raceFallback(ctx, cfg, endpoint, Options{}, context.DeadlineExceeded)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close("done")
	if c.Transport() != TransportQUIC || retry != nil || c.Status().FallbackReason != "" {
		t.Fatal("the second handshake should have won")
	}
	peer, err := server.Accept(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.CloseWithError(0, "done")
	if !c.Status().Connected {
		t.Fatal("closing the attempt terminated the established connection")
	}
}

func TestRetryDoesNotHideTrustFailure(t *testing.T) {
	cfg, peers := wsFixture(t)
	_, cfg.Address, _ = startLoopbackQUICServer(t)
	cfg.ServerName = "localhost"
	c, pending, err := DialWithQUICRetry(t.Context(), cfg, Options{})
	if err == nil || IsReachabilityError(err) || c != nil || pending != nil || len(peers) != 0 {
		t.Fatalf("invalid QUIC certificate should stop dialing: %v", err)
	}
	var both *DialError
	if errors.As(err, &both) {
		t.Fatal("certificate failure triggered fallback")
	}
}

func TestCancelConcurrentHandshakes(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	cfg := secureTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer close(release)
	cfg.Address = udpSink(t)
	cfg.QUICAttemptTimeout = 40 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, _, err := DialWithQUICRetry(ctx, cfg, Options{})
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("WSS did not start while QUIC was unreachable")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("dial ignored cancellation")
	}
}

func TestAbandonedSuccessfulHandshakeReleasesSocket(t *testing.T) {
	server, dest, roots := startLoopbackQUICServer(t)
	cfg := DialConfig{Address: dest, RootCAs: roots}.withDefaults()
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	ready := startHandshake(attempt, cfg.openQUIC)
	peer, err := server.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	// Do not receive from ready yet: the worker must close the connected
	// QUIC socket even if its caller never waits for a result.
	select {
	case <-peer.Context().Done():
	case <-ctx.Done():
		t.Fatal("abandoned handshake kept the peer alive")
	}
	if _, ok := <-ready; ok {
		t.Fatal("a canceled candidate escaped")
	}
}
