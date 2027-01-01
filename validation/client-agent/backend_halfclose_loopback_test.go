//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/client-agent/internal/agent"
	agentconfig "github.com/vkviyu/lyune-gateway/validation/client-agent/internal/config"
	"github.com/vkviyu/lyune-gateway/validation/client-agent/internal/gatewaytest"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	sdkclient "github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Run with -tags=integration -run TestBackendHalfCloseLoopback -count=1.
// LYUNE_GATEWAY_BIN must name a locally built gateway executable.
// All listeners use ephemeral loopback ports; TLS keys and config are temporary.
func TestBackendHalfCloseLoopback(t *testing.T) {
	for _, transport := range []string{"RawQUIC", "WSS"} {
		for _, scenario := range []string{"EarlyFIN", "STOP_SENDING"} {
			t.Run(transport+"/"+scenario, func(t *testing.T) {
				backend, rawAddr, wssAddr, _ := startHalfCloseGateway(t)
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				defer cancel()
				deadline, _ := ctx.Deadline()
				client := newHalfCloseClient(t, ctx, transport, rawAddr, wssAddr)

				open, err := protocol.NewOpen(protocol.DestService, 1, 0, protocol.ResponseRequired, 0, []byte(scenario))
				halfCloseCheck(t, err)
				client.send(halfCloseBytes(t, open), false)
				stream, err := backend.AcceptStream(ctx)
				halfCloseCheck(t, err)
				halfCloseCheck(t, stream.SetDeadline(deadline))
				got, err := protocol.ReadFrame(stream)
				halfCloseCheck(t, err)
				if got.Header != open.Header || !bytes.Equal(got.Body, open.Body) {
					t.Fatalf("backend got unexpected OPEN: %+v", got)
				}

				stop := scenario == "STOP_SENDING"
				if stop {
					stream.CancelRead(0x102) // Only gateway -> backend.
				}
				reply, err := protocol.NewOpen(protocol.DestService, 1, 0, protocol.ResponseRequired, protocol.FlagEOF, []byte("receipt:"+scenario))
				halfCloseCheck(t, err)
				want := halfCloseBytes(t, reply)
				_, err = stream.Write(want)
				halfCloseCheck(t, err)
				halfCloseCheck(t, stream.Close())
				if got := client.response(stop); !bytes.Equal(got, want) {
					t.Fatalf("final response through FIN = %q, want %q", got, want)
				}
				t.Log("exact business response and response FIN received with upload still open")
				if !stop {
					// Causally after the client observed response transport FIN.
					tail, err := protocol.NewData(protocol.FlagEOF, []byte("upload after response FIN"))
					halfCloseCheck(t, err)
					wantTail := halfCloseBytes(t, tail)
					client.send(wantTail, true)
					gotTail, err := io.ReadAll(stream)
					if err != nil || !bytes.Equal(gotTail, wantTail) {
						t.Fatalf("backend upload through FIN = %q, %v; want %q and clean FIN", gotTail, err, wantTail)
					}
					t.Log("backend received exact post-response upload and clean request FIN")
				}
			})
		}
	}
}

func TestBackendHalfCloseWithoutOpen(t *testing.T) {
	_, raw, wss, _ := startHalfCloseGateway(t)
	for _, transport := range []string{"RawQUIC", "WSS"} {
		t.Run(transport, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			deadline, _ := ctx.Deadline()
			c := dialHalfCloseSDK(t, ctx, transport, raw, wss)
			fin, err := c.OpenBidiStream(ctx)
			halfCloseCheck(t, err)
			if transport == "RawQUIC" {
				// Both stream IDs predate the entire 256-entry history.
				reset, err := c.OpenBidiStream(ctx)
				halfCloseCheck(t, err)
				for range 256 {
					halfCloseCheck(t, c.Heartbeat(ctx))
				}
				halfCloseCheck(t, reset.SetDeadline(deadline))
				reset.CancelWrite(17)
				if got, err := io.ReadAll(reset); len(got) != 0 || !sdkclient.RemoteStreamError(err) {
					t.Fatalf("RESET without OPEN got %q, %v", got, err)
				}
			}
			halfCloseCheck(t, fin.SetDeadline(deadline))
			halfCloseCheck(t, fin.Close())
			if got, err := io.ReadAll(fin); len(got) != 0 || !sdkclient.RemoteStreamError(err) {
				t.Fatalf("FIN without OPEN got %q, %v", got, err)
			}
			halfCloseCheck(t, c.Heartbeat(ctx))
		})
	}
}

// Run the SDK handler through the real Gateway. The client sends its final
// upload chunk only after reading the backend's response FIN.
func TestBackendHalfCloseSDK(t *testing.T) {
	// Feed the Go codec's golden OPEN and DATA bytes directly through the Zig Gateway.
	golden, err := os.ReadFile("../sdk/protocol/testdata/service-stream.bin")
	halfCloseCheck(t, err)
	openSize := protocol.OpenHeaderSize + len("head")
	if len(golden) <= openSize {
		t.Fatal("incomplete golden stream")
	}

	for _, transport := range []string{"RawQUIC", "WSS"} {
		for _, stop := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stop=%t", transport, stop), func(t *testing.T) {
				conn, raw, wss, _ := startHalfCloseGateway(t)
				ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
				finished := make(chan struct{})
				defer func() { cancel(); <-finished }()
				result := make(chan error, 1)
				go func() {
					defer close(finished)
					backend.ServeConn(ctx, conn, func(ctx context.Context, x *backend.Exchange) error {
						if stop {
							x.StopReading()
						}
						err := x.Respond([]byte("accepted"), true)
						if err == nil && !stop {
							var tail *protocol.Frame
							tail, err = x.ReadData()
							if err == nil && (!tail.Header.Flags.IsEOF() || string(tail.Body) != "tail") {
								err = errors.New("wrong upload after response FIN")
							}
						}
						result <- err
						return err
					})
				}()
				client := newHalfCloseClient(t, ctx, transport, raw, wss)
				client.send(golden[:openSize], false)
				want, err := protocol.NewOpen(protocol.DestService, 1, 0, protocol.ResponseNone, protocol.FlagEOF, []byte("accepted"))
				halfCloseCheck(t, err)
				if !bytes.Equal(client.response(stop), halfCloseBytes(t, want)) {
					t.Fatal("incorrect SDK response")
				}
				if !stop {
					client.send(golden[openSize:], true)
				}
				select {
				case err := <-result:
					halfCloseCheck(t, err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			})
		}
	}
}

// Exercise the agent's actual exchange implementation as well as the causally
// ordered transport probes above. This catches clients that cancel their reader
// when a remote STOP_SENDING makes a write or Close fail.
func TestBackendHalfCloseValidationAgent(t *testing.T) {
	for _, stop := range []bool{false, true} {
		name := "EarlyFIN"
		if stop {
			name = "STOP_SENDING"
		}
		t.Run(name, func(t *testing.T) {
			backend, rawAddr, _, _ := startHalfCloseGateway(t)
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			conn := connectHalfCloseAgent(t, ctx, rawAddr)
			done := make(chan agent.ExchangeResult, 1)
			go func() {
				done <- agent.RunExchange(ctx, conn, agent.ExchangeRequest{
					Kind: "service", Group: 1, Chunks: []string{"agent-head", "agent-tail"},
					DelayMS: 500, TimeoutMS: 6000, ResponseMode: "required",
				})
			}()
			stream, err := backend.AcceptStream(ctx)
			halfCloseCheck(t, err)
			deadline, _ := ctx.Deadline()
			halfCloseCheck(t, stream.SetDeadline(deadline))
			head, err := protocol.ReadFrame(stream)
			halfCloseCheck(t, err)
			if head.Header.Type != protocol.FrameOpen || head.Header.Flags.IsEOF() || string(head.Body) != "agent-head" {
				t.Fatalf("unexpected agent OPEN: %+v", head)
			}
			if stop {
				stream.CancelRead(0x102)
			}
			reply, err := protocol.NewOpen(protocol.DestService, 1, 0, protocol.ResponseRequired, protocol.FlagEOF, []byte("agent-receipt"))
			halfCloseCheck(t, err)
			halfCloseCheck(t, protocol.WriteFrame(stream, reply))
			halfCloseCheck(t, stream.Close())
			select {
			case result := <-done:
				if result.Error != "" || len(result.ResponseFrames) != 1 {
					t.Fatalf("agent failed to retain business response: %+v", result)
				}
				frame := result.ResponseFrames[0]
				if frame.Type != "OPEN" || frame.DestKind != 1 || frame.Group != 1 || frame.RouteKey != 0 || !frame.EOF || frame.Body != "agent-receipt" {
					t.Fatalf("agent response changed: %+v", frame)
				}
				if stop {
					if len(result.RequestFrames) != 1 {
						t.Fatalf("agent did not stop upload: %+v", result)
					}
				} else {
					if len(result.RequestFrames) != 2 || frame.ObservedMS >= result.RequestFrames[1].ObservedMS {
						t.Fatalf("agent did not upload after observing business response: %+v", result)
					}
					tail, err := protocol.NewData(protocol.FlagEOF, []byte("agent-tail"))
					halfCloseCheck(t, err)
					got, err := io.ReadAll(stream)
					halfCloseCheck(t, err)
					if !bytes.Equal(got, halfCloseBytes(t, tail)) {
						t.Fatalf("agent tail not delivered to backend: %q", got)
					}
				}
			case <-ctx.Done():
				t.Fatal("validation agent did not complete")
			}
			// Prove the physical connection survives cancellation/half close.
			ping := agent.RunExchange(ctx, conn, agent.ExchangeRequest{
				Kind: "control", RouteKey: protocol.ControlPing, Chunks: []string{"after-half-close"},
				TimeoutMS: 1000, ResponseMode: "required",
			})
			if ping.Error != "" || len(ping.ResponseFrames) != 1 || ping.ResponseFrames[0].RouteKey != protocol.ControlPong || ping.ResponseFrames[0].Body != "after-half-close" {
				t.Fatalf("same-connection ping failed: %+v", ping)
			}
			t.Log("real agent exchange retained business response; same-connection ping passed")
		})
	}
}

func halfCloseCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func halfCloseBytes(t *testing.T, frame *protocol.Frame) []byte {
	t.Helper()
	var buf bytes.Buffer
	halfCloseCheck(t, protocol.WriteFrame(&buf, frame))
	return buf.Bytes()
}

type halfCloseClient struct {
	send     func([]byte, bool)
	response func(expectStop bool) []byte
}

func connectHalfCloseAgent(t *testing.T, ctx context.Context, addr string) *quic.Conn {
	t.Helper()
	// Reuse the real validation agent connect path. Explicit stream operations
	// let the next upload depend on receipt of FIN instead of a timed delay.
	srv := agent.New(agentconfig.Config{})
	req := httptest.NewRequestWithContext(ctx, "POST", "/api/connect", strings.NewReader(fmt.Sprintf(
		`{"address":%q,"server_name":"localhost","insecure_skip_verify":true}`, addr)))
	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("agent connect: %s", w.Body.String())
	}
	conn, err := srv.DiagnosticConn()
	halfCloseCheck(t, err)
	t.Cleanup(func() { _ = conn.CloseWithError(0, "test done") })
	return conn
}

func dialHalfCloseSDK(t *testing.T, ctx context.Context, transport, raw, wss string) *sdkclient.Client {
	t.Helper()
	cfg := sdkclient.DialConfig{ServerName: "localhost", InsecureSkipVerify: true}
	if transport == "RawQUIC" {
		cfg.Address = raw
	} else {
		cfg.WSS = &sdkclient.WSSConfig{URL: "wss://" + wss + protocol.WSSPath, Origin: "http://127.0.0.1"}
	}
	c, err := sdkclient.Dial(ctx, cfg, sdkclient.Options{})
	halfCloseCheck(t, err)
	t.Cleanup(func() { c.Close("test done") })
	return c
}

func newHalfCloseClient(t *testing.T, ctx context.Context, transport, raw, wss string) halfCloseClient {
	t.Helper()
	if transport == "RawQUIC" {
		s, err := connectHalfCloseAgent(t, ctx, raw).OpenStreamSync(ctx)
		halfCloseCheck(t, err)
		return halfCloseStream(t, ctx, s)
	}
	s, err := dialHalfCloseSDK(t, ctx, transport, raw, wss).OpenBidiStream(ctx)
	halfCloseCheck(t, err)
	return halfCloseStream(t, ctx, s)
}

func halfCloseStream(t *testing.T, ctx context.Context, s sdkclient.RequestStream) halfCloseClient {
	t.Helper()
	deadline, _ := ctx.Deadline()
	halfCloseCheck(t, s.SetDeadline(deadline))
	return halfCloseClient{
		send: func(b []byte, fin bool) {
			_, err := s.Write(b)
			halfCloseCheck(t, err)
			if fin {
				halfCloseCheck(t, s.Close())
			}
		},
		response: func(stop bool) []byte {
			b, err := io.ReadAll(s)
			halfCloseCheck(t, err)
			if stop {
				select {
				case <-s.Context().Done():
					if !sdkclient.RemoteStreamError(context.Cause(s.Context())) {
						t.Fatalf("expected remote STOP_SENDING, got %v", context.Cause(s.Context()))
					}
				case <-ctx.Done():
					t.Errorf("missing STOP_SENDING on upload; received response %q", b)
				}
			}
			return b
		},
	}
}

func startHalfCloseGateway(t *testing.T) (backend *quic.Conn, rawAddr, wssAddr string, probe gatewaytest.Probe) {
	t.Helper()
	dir := t.TempDir()
	bin := os.Getenv("LYUNE_GATEWAY_BIN")
	if bin == "" {
		t.Fatal("set LYUNE_GATEWAY_BIN to an absolute path to a locally built gateway")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("LYUNE_GATEWAY_BIN must be absolute")
	}
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if out, err := exec.Command("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=localhost", "-keyout", key, "-out", cert).CombinedOutput(); err != nil {
		t.Fatalf("generate temporary TLS identity: %v: %s", err, out)
	}
	pair, err := tls.LoadX509KeyPair(cert, key)
	halfCloseCheck(t, err)
	listener, err := quic.ListenAddr("127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{pair}, NextProtos: []string{protocol.ALPN}}, nil)
	halfCloseCheck(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	halfCloseCheck(t, err)
	defer udp.Close()
	tcp, err := net.Listen("tcp4", "127.0.0.1:0")
	halfCloseCheck(t, err)
	defer tcp.Close()
	rawAddr, wssAddr = udp.LocalAddr().String(), tcp.Addr().String()
	config := fmt.Sprintf(`{
		"runtime":{"workers":1,"backend_receive_slots_per_worker":32},
		"listeners":{
			"tls":{"certificate_file":%q,"private_key_file":%q},
			"quic":{"host":"127.0.0.1","port":%d},
			"wss":{"host":"127.0.0.1","port":%d,"allowed_origins":["http://127.0.0.1"]}
		},
		"backends":{"test":{"transport":"quic","endpoints":[{"host":"127.0.0.1","port":%d}],"tls":{"verify_certificate":false}}},
		"realms":[{"id":0,"default":true,"auth":"disabled","routes":[{"group":1,"route_key":0,"backend":"test"}]}]
	}`, cert, key, udp.LocalAddr().(*net.UDPAddr).Port, tcp.Addr().(*net.TCPAddr).Port, listener.Addr().(*net.UDPAddr).Port)
	configPath := filepath.Join(dir, "gateway.json")
	halfCloseCheck(t, os.WriteFile(configPath, []byte(config), 0600))
	log, err := os.Create(filepath.Join(dir, "gateway.log"))
	halfCloseCheck(t, err)
	defer log.Close()
	cmd := exec.Command(bin, "server", "--config", configPath)
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, log, log
	halfCloseCheck(t, udp.Close())
	halfCloseCheck(t, tcp.Close())
	halfCloseCheck(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() {
			b, _ := os.ReadFile(log.Name())
			t.Logf("gateway log:\n%s", b)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	backend, err = listener.Accept(ctx)
	halfCloseCheck(t, err)
	t.Cleanup(func() { _ = backend.CloseWithError(0, "test done") })
	return backend, rawAddr, wssAddr, gatewaytest.Probe{Process: cmd.Process, Log: log.Name()}
}
