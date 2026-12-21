package client

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const testOrigin = "https://app.example.com"

func secureTestServer(t *testing.T, handler http.Handler) DialConfig {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	t.Cleanup(server.Close)
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())
	return DialConfig{WSS: &WSSConfig{URL: "wss://" + server.Listener.Addr().String(), Origin: testOrigin}, ServerName: "example.com", RootCAs: pool, Timeout: 3 * time.Second}
}

// The socket is intentionally dialed by IP. Require the DNS identity in
// both TLS and HTTP, mirroring the gateway's named-realm policy.
func wsFixture(t *testing.T) (DialConfig, <-chan *websocket.Conn) {
	t.Helper()
	peers := make(chan *websocket.Conn, 8)
	cfg := secureTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, _ := net.SplitHostPort(r.Host)
		if r.URL.RequestURI() != protocol.WSSPath || host != "example.com" || r.TLS.ServerName != host || r.Header.Get("Sec-WebSocket-Protocol") != protocol.WSSSubprotocol {
			http.Error(w, "wrong endpoint", http.StatusBadRequest)
			return
		}
		up := websocket.Upgrader{Subprotocols: []string{protocol.WSSSubprotocol}, CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == testOrigin }}
		peer, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		select {
		case peers <- peer:
		default:
			_ = peer.Close()
		}
	}))
	t.Cleanup(func() {
		for {
			select {
			case p := <-peers:
				_ = p.Close()
			default:
				return
			}
		}
	})
	return cfg, peers
}

func takePeer(t *testing.T, peers <-chan *websocket.Conn) *websocket.Conn {
	t.Helper()
	select {
	case p := <-peers:
		t.Cleanup(func() { _ = p.Close() })
		_ = p.SetReadDeadline(time.Now().Add(5 * time.Second))
		return p
	case <-time.After(2 * time.Second):
		t.Fatal("WebSocket handshake did not finish")
	}
	return nil
}

func udpSink(t *testing.T) string {
	t.Helper()
	conn, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn.LocalAddr().String()
}

func TestDialWSSAndQUICFallback(t *testing.T) {
	cfg, peers := wsFixture(t)
	for _, fallback := range []bool{false, true} {
		t.Run(fmt.Sprintf("fallback=%t", fallback), func(t *testing.T) {
			if fallback {
				cfg.Address = udpSink(t)
				cfg.QUICAttemptTimeout = 90 * time.Millisecond
			}
			ctx, cancel := context.WithCancel(t.Context())
			c, err := Dial(ctx, cfg, Options{})
			cancel()
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close("test")
			peer := takePeer(t, peers)
			s := c.Status()
			if !s.Connected || s.Transport != TransportWSS || c.Transport() != TransportWSS || s.Subprotocol != "lyune.v2" || s.ServerName != cfg.ServerName || s.LocalAddress == "" || s.RemoteAddress == "" || s.Target != cfg.WSS.URL+protocol.WSSPath || (s.FallbackReason != "") != fallback {
				t.Fatalf("bad WSS status: %+v", s)
			}
			if _, err = c.ActiveConn(); !errors.Is(err, ErrNotQUIC) || c.Conn() != nil {
				t.Fatal("WSS exposed a QUIC connection")
			}
			if err = peer.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(4002, "closed"), time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			select {
			case <-c.Closed():
			case <-time.After(time.Second):
				t.Fatal("remote close ignored")
			}
			var closed *websocket.CloseError
			if !errors.Is(c.CloseCause(), ErrKicked) || !errors.As(c.CloseCause(), &closed) || closed.Code != 4002 || c.Status().Connected {
				t.Fatalf("close state: %v", c.CloseCause())
			}
			remoteCause := c.Status().ConnectionClosedBy
			c.Close("already closed")
			if c.Status().ConnectionClosedBy != remoteCause {
				t.Fatal("local cleanup masked the peer close")
			}
			if len(peers) != 0 {
				t.Fatal("a closed connection redialed")
			}
		})
	}
}

func TestDialNeverDowngradesQUICTrustOrCancellation(t *testing.T) {
	var attempts atomic.Int32
	cfg := secureTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		http.Error(w, "unexpected fallback", http.StatusBadRequest)
	}))
	l, addr, roots := startLoopbackQUICServer(t)
	cfg.Address = addr
	cfg.ServerName = "localhost"
	cfg.QUICAttemptTimeout = time.Second
	_, err := Dial(t.Context(), cfg, Options{})
	var both *DialError
	if err == nil || errors.As(err, &both) || attempts.Load() != 0 {
		t.Fatalf("QUIC certificate error triggered fallback: %v", err)
	}
	cfg.RootCAs = roots
	c, err := Dial(t.Context(), cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close("done")
	if c.Transport() != TransportQUIC || c.Conn() == nil || c.Status().FallbackReason != "" {
		t.Fatal("QUIC was not preferred")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	peer, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = peer.CloseWithError(0, "done"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-c.Closed():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cfg.Address = udpSink(t)
	short, stop := context.WithTimeout(t.Context(), 60*time.Millisecond)
	defer stop()
	if _, err = Dial(short, cfg, Options{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	canceled, abort := context.WithCancel(t.Context())
	abort()
	if _, err = Dial(canceled, cfg, Options{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cfg.Address = "missing-port"
	if _, err = Dial(t.Context(), cfg, Options{}); err == nil || attempts.Load() != 0 {
		t.Fatalf("unexpected fallback: %v", err)
	}
}

func TestDialRejectsInvalidWSSConfigurationAndUpgrade(t *testing.T) {
	cfg, peers := wsFixture(t)
	valid := *cfg.WSS
	for _, url := range []string{"ws://example.com", "wss://example.com/other", "wss://example.com:0", "wss://user@example.com", "wss://example.com/?x=1", "wss://example.com/#x", "wss://example.com:99999", "wss://example.com/%6cyune/v2", ""} {
		cfg.WSS = &WSSConfig{URL: url}
		if _, err := Dial(t.Context(), cfg, Options{}); err == nil {
			t.Fatalf("accepted %q", url)
		}
	}
	cfg.WSS = &valid
	cfg.ServerName = "wrong.invalid"
	if _, err := Dial(t.Context(), cfg, Options{}); err == nil {
		t.Fatal("bad certificate identity accepted")
	}
	cfg.ServerName = "example.com"
	cfg.WSS.Origin = "https://denied.example.com"
	if _, err := Dial(t.Context(), cfg, Options{}); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("denied origin: %v", err)
	}
	if len(peers) > 0 {
		t.Fatal("unexpected WebSocket connected")
	}

	cfg = secureTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		if p, err := u.Upgrade(w, r, nil); err == nil {
			_ = p.Close()
		}
	}))
	if _, err := Dial(t.Context(), cfg, Options{}); !errors.Is(err, ErrWSSSubprotocol) {
		t.Fatal(err)
	}
	cfg.Address = udpSink(t)
	cfg.QUICAttemptTimeout = 60 * time.Millisecond
	var both *DialError
	if _, err := Dial(t.Context(), cfg, Options{}); !errors.As(err, &both) || !errors.Is(both.QUIC, context.DeadlineExceeded) || !errors.Is(err, ErrWSSSubprotocol) {
		t.Fatalf("expected both causes, got %v", err)
	}
}

func TestCancelDuringWSSUpgrade(t *testing.T) {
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
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() { _, err := Dial(ctx, cfg, Options{}); finished <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("Upgrade did not start")
	}
	cancel()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Upgrade did not honor cancellation")
	}
}

func TestWSSRequiresDNSIdentityForTheGateway(t *testing.T) {
	cfg, peers := wsFixture(t)
	for _, invalid := range []string{"", "127.0.0.1", "::1", "localhost:8444"} {
		cfg.ServerName = invalid
		if _, err := Dial(t.Context(), cfg, Options{}); err == nil || !strings.Contains(err.Error(), "ServerName") {
			t.Fatalf("name %q: %v", invalid, err)
		}
	}
	cfg.ServerName = "example.com."
	c, err := Dial(t.Context(), cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close("test")
	takePeer(t, peers)
	if c.Status().ServerName != "example.com" {
		t.Fatalf("SNI mismatch %q", c.Status().ServerName)
	}
}
