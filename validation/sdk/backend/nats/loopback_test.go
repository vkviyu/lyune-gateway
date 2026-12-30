//go:build natsintegration

package natsbackend_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend/nats"
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
)

const prefix = "lyune.regression"

type process struct {
	cmd  *exec.Cmd
	path string
	done chan struct{}
	err  error
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func start(t *testing.T, bin string, args ...string) *process {
	t.Helper()
	log, err := os.CreateTemp(t.TempDir(), "log")
	check(t, err)
	defer log.Close()
	p := &process{cmd: exec.Command(bin, args...), path: log.Name(), done: make(chan struct{})}
	p.cmd.Stdout, p.cmd.Stderr = log, log
	check(t, p.cmd.Start())
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		p.stop(t)
		if log := p.log(); strings.Contains(log, "leaked") || strings.Contains(log, "invalid state in submission queue") || strings.Contains(log, "[NATS] shutdown:") {
			t.Error("gateway leaked resources or reported a queue error")
		}
		if p.err != nil {
			t.Errorf("unexpected exit from %s: %v", filepath.Base(bin), p.err)
		}
		if t.Failed() {
			t.Logf("%s\n%s", filepath.Base(bin), p.log())
		}
	})
	return p
}

func (p *process) stop(t *testing.T) {
	t.Helper()
	select {
	case <-p.done:
		return
	default:
	}
	_ = p.cmd.Process.Signal(os.Interrupt)
	select {
	case <-p.done:
		if p.err != nil {
			t.Errorf("exit %s: %v", p.cmd.Path, p.err)
		}
	case <-time.After(6 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
		t.Errorf("shutdown timed out: %s", p.cmd.Path)
	}
}

func (p *process) log() string {
	data, _ := os.ReadFile(p.path)
	return string(data)
}

func (p *process) wait(t *testing.T, marker string, count int) {
	t.Helper()
	for end := time.Now().Add(8 * time.Second); time.Now().Before(end); {
		select {
		case <-p.done:
			t.Fatalf("%s exited: %v\n%s", p.cmd.Path, p.err, p.log())
		default:
		}
		if strings.Count(p.log(), marker) >= count {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("missing %q (%d)\n%s", marker, count, p.log())
}

func port(t *testing.T, network string) int {
	if network == "udp" {
		l, err := net.ListenPacket("udp4", "127.0.0.1:0")
		check(t, err)
		defer l.Close()
		return l.LocalAddr().(*net.UDPAddr).Port
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func cert(name string) string { return filepath.Join(os.Getenv("LYUNE_NATS_CERT_DIR"), name) }
func address(p int) string    { return fmt.Sprintf("127.0.0.1:%d", p) }
func (c credentials) broker(t *testing.T, p int, leaf string) *process {
	args := []string{"-a", "127.0.0.1", "-p", fmt.Sprint(p),
		"-tls", "-tlsverify", "-tlscacert", cert("ca.pem"), "-tlscert", cert(leaf), "-tlskey", cert("leaf.key")}
	if c.config != "" {
		args = append(args, "-c", c.config)
	}
	proc := start(t, os.Getenv("LYUNE_NATS_SERVER"), args...)
	proc.wait(t, "Server is ready", 1)
	return proc
}

func tlsOptions() []nats.Option {
	return []nats.Option{nats.RootCAs(cert("ca.pem")), nats.ClientCert(cert("leaf.pem"), cert("leaf.key"))}
}

func (c credentials) serviceOptions() []nats.Option {
	options := tlsOptions()
	if c.reactor != "" {
		options = append(options, nats.UserCredentials(c.reactor))
	}
	return options
}

func serve(t *testing.T, cfg natsbackend.Config, handler backend.Handler) <-chan struct{} {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	ready := make(chan struct{}, 8)
	cfg.Ready = func() {
		select {
		case ready <- struct{}{}:
		case <-ctx.Done():
		}
	}
	done := make(chan struct{})
	var err error
	go func() { err = natsbackend.Serve(ctx, cfg, handler); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
			if err != nil {
				t.Errorf("replica stopped: %v", err)
			}
		case <-time.After(4 * time.Second):
			t.Error("replica did not stop")
		}
	})
	select {
	case <-done:
		t.Fatalf("replica startup: %v", err)
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("replica not ready")
	}
	return ready
}

func direct(t *testing.T, p int) {
	pair, err := tls.LoadX509KeyPair(cert("leaf.pem"), cert("leaf.key"))
	check(t, err)
	cfg := &tls.Config{Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: testRoots(t)}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- backend.Serve(ctx, backend.Config{Addr: address(p), TLS: cfg},
			func(_ context.Context, x *backend.Exchange) error {
				return x.Respond(append([]byte("direct:"), x.Open.Body...), true)
			})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && err != context.Canceled {
				t.Error(err)
			}
		case <-time.After(4 * time.Second):
			t.Error("direct listener did not stop")
		}
	})
}

type object = map[string]any

type relayFixture struct {
	auth                              credentials
	path                              string
	gateway, direct, relay, wrongHost int
	broker                            *process
	maxPendingBytes                   int
}

func newRelayFixture(t *testing.T, auth credentials) *relayFixture {
	t.Helper()
	f := &relayFixture{
		auth: auth, path: filepath.Join(t.TempDir(), "gateway.json"),
		gateway: port(t, "udp"), direct: port(t, "udp"), relay: port(t, "tcp"),
	}
	for f.direct == f.gateway {
		f.direct = port(t, "udp")
	}
	f.broker = auth.broker(t, f.relay, "leaf.pem")
	// Only the second endpoint has handlers. The first presents a trusted
	// certificate for a different host and must fail before user login.
	f.wrongHost = port(t, "tcp")
	auth.broker(t, f.wrongHost, "wrong-host.pem")
	direct(t, f.direct)
	return f
}

func (f *relayFixture) serviceConfig() natsbackend.Config {
	return natsbackend.Config{
		URL: "tls://" + address(f.relay), SubjectPrefix: prefix, Options: f.auth.serviceOptions(),
		ReconnectWait: 80 * time.Millisecond, IdleTimeout: 12 * time.Second,
	}
}

func (f *relayFixture) startGateway(t *testing.T) *process {
	t.Helper()
	f.writeConfig(t, false)
	g := start(t, os.Getenv("LYUNE_GATEWAY_BIN"), "server", "--config", f.path)
	g.wait(t, "[NATS] broker ready", 1)
	g.wait(t, "[BACKEND] transport ready", 8)
	g.wait(t, "[NATS] broker endpoint 0 unavailable", 1)
	return g
}

func (f *relayFixture) writeConfig(t *testing.T, hot bool) {
	t.Helper()
	var realms []object
	for realm, host := range map[int]string{7: "localhost", 8: "b.test"} {
		routes := []object{
			{"group": 1, "route_key": realm, "backend": "broker", "handles": []string{"auth", "lifecycle"}},
			{"group": 2, "route_key": 0, "backend": "broker"},
			{"group": 2, "route_key": 1, "backend": "broker"},
			{"group": 2, "route_key": 2, "backend": "direct"},
		}
		if hot {
			routes = append(routes, object{"group": 2, "route_key": 3, "backend": "broker"})
		}
		realms = append(realms, object{"id": realm, "server_names": []string{host}, "auth": "required", "routes": routes})
	}
	natsConfig := object{"subject_prefix": prefix, "reconnect_wait_ms": 80, "connect_timeout_ms": 1000, "max_inflight": 32}
	if f.maxPendingBytes > 0 {
		natsConfig["max_pending_bytes"] = f.maxPendingBytes
	}
	if f.auth.gateway != "" {
		natsConfig["credentials_file"] = f.auth.gateway
	}
	config := object{
		"runtime": object{"workers": 1},
		"listeners": object{
			"tls":  object{"certificate_file": cert("leaf.pem"), "private_key_file": cert("leaf.key")},
			"quic": object{"host": "127.0.0.1", "port": f.gateway, "idle_timeout_ms": 60000, "max_datagram_frame_size": 1200}},
		"backends": object{
			"direct": object{"transport": "quic", "endpoints": []object{{"host": "localhost", "port": f.direct}}, "tls": object{"root_certificate_file": cert("ca.pem"), "client_certificate_file": cert("leaf.pem"), "client_private_key_file": cert("leaf.key")}},
			"broker": object{"transport": "nats", "endpoints": []object{{"host": "127.0.0.1", "port": f.wrongHost}, {"host": "127.0.0.1", "port": f.relay}},
				"tls":  object{"root_certificate_file": cert("ca.pem"), "client_certificate_file": cert("leaf.pem"), "client_private_key_file": cert("leaf.key")},
				"nats": natsConfig}},
		"realms": realms,
	}
	data, err := json.Marshal(config)
	check(t, err)
	check(t, os.WriteFile(f.path, data, 0600))
}

func testRoots(t *testing.T) *x509.CertPool {
	t.Helper()
	ca, err := os.ReadFile(cert("ca.pem"))
	check(t, err)
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		t.Fatal("invalid CA")
	}
	return pool
}

func dial(t *testing.T, p int, sni string) *client.Client {
	t.Helper()
	c, err := client.Dial(t.Context(), client.DialConfig{Address: address(p), ServerName: sni, RootCAs: testRoots(t), Timeout: 3 * time.Second}, client.Options{})
	check(t, err)
	t.Cleanup(func() { c.Close("done") })
	return c
}

func parallel(t *testing.T, count int, work func(int) error) {
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			if err := work(i); err != nil {
				t.Errorf("exchange %d: %v", i, err)
			}
		})
	}
	wg.Wait()
}
