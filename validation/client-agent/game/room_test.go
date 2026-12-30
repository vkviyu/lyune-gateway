//go:build game

// Package game exercises the real gateway on loopback. The test backend grants
// membership using the tokens supplied by the gateway during authentication.
package game

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/client-agent/internal/gatewaytest"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const roomID = 124

type member struct {
	index  int
	token  protocol.ConnToken
	server *backend.Peer
}

type roomConfig struct {
	players, workers, maintenanceMS int
	wssPort                         int                               // optional SDK interop listener
	serveConn                       func(context.Context, *quic.Conn) // optional backend with explicit FIN control
}

type lobby struct {
	gateway gatewaytest.Probe
	dial    client.DialConfig
	members chan member
	offline chan protocol.SessionLifecycle
	echoes  chan string
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// ServeConn keeps the gateway's independent connection per route. Retain the
// peer that actually authenticated each player for the later join_group.
func (l *lobby) serve(ctx context.Context, conn *quic.Conn) {
	backend.ServeConn(ctx, conn, func(ctx context.Context, x *backend.Exchange) error {
		h := x.Open.Header
		if h.DestKind == protocol.DestService {
			if l.echoes != nil {
				select {
				case l.echoes <- string(x.Open.Body):
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return x.Respond(x.Open.Body, true)
		}
		if h.RouteKey == protocol.ControlSessionOnline || h.RouteKey == protocol.ControlSessionOffline {
			event, err := protocol.ParseSessionLifecycle(x.Open.Body)
			if err != nil {
				return err
			}
			if h.RouteKey == protocol.ControlSessionOffline {
				select {
				case l.offline <- event:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}
		if h.RouteKey != protocol.ControlAuthRequest {
			return fmt.Errorf("unexpected control %x", h.RouteKey)
		}
		realm, token, b, err := protocol.ParseAuthContext(x.Open.Body)
		if err != nil || realm != 0 || len(b) != 2 {
			return fmt.Errorf("invalid player credentials")
		}
		index := int(binary.BigEndian.Uint16(b))
		if index >= cap(l.members) {
			return fmt.Errorf("player index %d out of range", index)
		}
		select {
		case l.members <- member{index, token, x.Peer}:
		case <-ctx.Done():
			return ctx.Err()
		}
		grant, err := protocol.BuildAuthGrant(uint64(index+1), 900, nil)
		if err != nil {
			return err
		}
		frame, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlAuthSuccess, protocol.ResponseNone, protocol.FlagEOF, grant)
		if err != nil {
			return err
		}
		return x.WriteFrame(frame)
	})
}

func startLobby(t *testing.T, cfg roomConfig) *lobby {
	t.Helper()
	bin := os.Getenv("LYUNE_GATEWAY_BIN")
	if !filepath.IsAbs(bin) {
		t.Fatal("set LYUNE_GATEWAY_BIN to an absolute path or use validation/run-game-regression.sh")
	}
	dir := t.TempDir()
	crt, key := filepath.Join(dir, "localhost.pem"), filepath.Join(dir, "localhost.key")
	var wss string
	if cfg.wssPort != 0 {
		dir := os.Getenv("LYUNE_SDK_CERT_DIR")
		crt, key = filepath.Join(dir, "leaf.pem"), filepath.Join(dir, "leaf.key")
		wss = fmt.Sprintf(`,"wss":{"host":"127.0.0.1","port":%d,"allowed_origins":["http://localhost:5173"]}`, cfg.wssPort)
	} else if out, err := exec.Command("openssl", "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256", "-days", "1", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-keyout", key, "-out", crt).CombinedOutput(); err != nil {
		t.Fatalf("generate certificate: %v: %s", err, out)
	}
	pair, err := tls.LoadX509KeyPair(crt, key)
	check(t, err)
	roots := x509.NewCertPool()
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	check(t, err)
	roots.AddCert(leaf)
	listener, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{protocol.ALPN}, MinVersion: tls.VersionTLS13}, nil)
	check(t, err)
	// Keep the backend alive until the last offline event and gateway exit.
	ctx, cancel := context.WithCancel(context.Background())
	var servers sync.WaitGroup
	t.Cleanup(func() { cancel(); _ = listener.Close(); servers.Wait() })
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	check(t, err)
	defer udp.Close()
	l := &lobby{members: make(chan member, cfg.players), offline: make(chan protocol.SessionLifecycle, cfg.players), dial: client.DialConfig{Address: udp.LocalAddr().String(), ServerName: "localhost", RootCAs: roots, Timeout: 4 * time.Second}}
	if cfg.wssPort != 0 {
		l.echoes = make(chan string, 2)
	}
	serve := cfg.serveConn
	if serve == nil {
		serve = l.serve
	}
	servers.Go(func() {
		for {
			conn, err := listener.Accept(ctx)
			if err != nil {
				return
			}
			servers.Go(func() { serve(ctx, conn) })
		}
	})
	config := fmt.Sprintf(`{
   "runtime":{"workers":%d,"backend_poll_interval_ms":%d},
   "listeners":{"tls":{"certificate_file":%q,"private_key_file":%q},
     "quic":{"host":"127.0.0.1","port":%d,"max_datagram_frame_size":1200}%s},
   "backends":{"room":{"transport":"quic","endpoints":[{"host":"127.0.0.1","port":%d}],"tls":{"verify_certificate":false}}},
   "realms":[{"id":0,"default":true,"auth":"required","routes":[
     {"group":1,"route_key":0,"backend":"room"},
     {"group":1,"route_key":1,"backend":"room","handles":["auth"]},
     {"group":1,"route_key":3,"backend":"room","handles":["lifecycle"]}
   ]}]
 }`, cfg.workers, cfg.maintenanceMS, crt, key, udp.LocalAddr().(*net.UDPAddr).Port, wss, listener.Addr().(*net.UDPAddr).Port)
	path := filepath.Join(dir, "gateway.json")
	check(t, os.WriteFile(path, []byte(config), 0600))
	log, err := os.Create(filepath.Join(dir, "gateway.log"))
	check(t, err)
	defer log.Close()
	cmd := exec.Command(bin, "server", "--config", path)
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, log, log
	check(t, udp.Close())
	check(t, cmd.Start())
	l.gateway = gatewaytest.Probe{Process: cmd.Process, Log: log.Name()}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("gateway stopped: %v", err)
			}
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("gateway did not drain")
		}
		if state := cmd.ProcessState; state != nil {
			t.Logf("gateway_user_cpu=%v gateway_system_cpu=%v", state.UserTime(), state.SystemTime())
		}
		output, err := os.ReadFile(log.Name())
		if err != nil {
			t.Error(err)
			return
		}
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "invalid state in submission queue") || strings.Contains(line, "[LIFECYCLE] cannot send event") || strings.Contains(line, "panic:") {
				t.Errorf("gateway: %s", line)
			}
		}
		if t.Failed() {
			t.Logf("gateway accepted %d sessions and emitted %d offline events",
				bytes.Count(output, []byte("[CONN] new raw_quic session")),
				bytes.Count(output, []byte("[LIFECYCLE] offline")))
		}
	})
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("gateway exited on startup: %v", err)
		default:
		}
		b, err := os.ReadFile(log.Name())
		check(t, err)
		if bytes.Count(b, []byte("[BACKEND] transport ready")) >= 3*cfg.workers {
			return l
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("routes did not become ready")
	return nil
}

func join(t *testing.T, cfg roomConfig) []*client.Client {
	t.Helper()
	return joinRoom(t, cfg, nil).clients
}

type joinedRoom struct {
	clients []*client.Client
	peer    *backend.Peer
	members []protocol.ConnToken
}

func joinRoom(t *testing.T, cfg roomConfig, setup func(int, *client.DialConfig) client.Options) joinedRoom {
	t.Helper()
	l := startLobby(t, cfg)
	players := cfg.players
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	clients := make([]*client.Client, players)
	admissionErrors := make([]error, players)
	var wg sync.WaitGroup
	for i := range players {
		wg.Go(func() {
			dial := l.dial
			var opts client.Options
			if setup != nil {
				opts = setup(i, &dial)
			}
			c, err := client.Dial(ctx, dial, opts)
			if err != nil {
				admissionErrors[i] = err
				return
			}
			clients[i] = c
			grant, err := c.Authenticate(ctx, binary.BigEndian.AppendUint16(nil, uint16(i)))
			if err != nil {
				admissionErrors[i] = err
				return
			}
			if grant.DestID != uint64(i+1) {
				admissionErrors[i] = fmt.Errorf("unexpected destination %d", grant.DestID)
			}
		})
	}
	wg.Wait()
	tokens := make([]protocol.ConnToken, players)
	t.Cleanup(func() {
		for _, c := range clients {
			if c != nil {
				c.Close("end of game")
			}
		}
		if !t.Failed() {
			l.expectOffline(t, tokens)
		}
	})
	for i, err := range admissionErrors {
		if err != nil {
			t.Errorf("player %d: %v", i, err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
	peers := make([]*backend.Peer, players)
	for range players {
		select {
		case m := <-l.members:
			if peers[m.index] != nil {
				t.Fatal("duplicate admission")
			}
			peers[m.index] = m.server
			tokens[m.index] = m.token
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	check(t, peers[0].JoinGroup(ctx, roomID, tokens))
	// Each worker applies join_group in its own event loop. Only the first
	// binding on that worker can race with the asynchronous control message.
	bound := make(map[*backend.Peer]bool, cfg.workers)
	for i, c := range clients {
		for {
			err := c.BindChannel(ctx, channel(i), roomID)
			if err == nil {
				bound[peers[i]] = true
				break
			}
			var ge *client.GatewayError
			if bound[peers[i]] || !errors.As(err, &ge) || ge.Reason != "not a member of that group" || ctx.Err() != nil {
				t.Fatalf("bind player %d: %v", i, err)
			}
			time.Sleep(time.Millisecond)
		}
	}
	return joinedRoom{clients: clients, peer: peers[0], members: tokens}
}

// Close the clients before the gateway, and the gateway before the backend.
// A clean log alone cannot prove that each offline event reached the backend.
func (l *lobby) expectOffline(t *testing.T, tokens []protocol.ConnToken) {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	seen := make([]bool, len(tokens))
	for n := range tokens {
		select {
		case event := <-l.offline:
			if event.DestID == 0 || event.DestID > uint64(len(tokens)) {
				t.Errorf("unexpected offline destination %d", event.DestID)
				return
			}
			i := event.DestID - 1
			if seen[i] || event.ConnToken != tokens[i] || event.Realm != 0 || event.Sequence < 2 {
				t.Errorf("duplicate or invalid offline event for player %d", i)
			}
			seen[i] = true
		case <-deadline.C:
			t.Errorf("backend received %d of %d offline events", n, len(tokens))
			return
		}
	}
}

func channel(i int) uint8 { return uint8(i % protocol.DatagramChannels) }
