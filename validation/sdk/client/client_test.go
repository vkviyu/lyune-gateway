package client

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestClientProtocolExchangesAndPushes(t *testing.T) {
	listener, addr, rootCAs := startLoopbackQUICServer(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	pushed := make(chan Push, 2)
	serverDone := make(chan error, 1)
	go func() {
		serverDone <- serveProtocolPeer(ctx, listener)
	}()

	cli, err := Dial(ctx, DialConfig{
		Address:    addr,
		ServerName: "localhost",
		RootCAs:    rootCAs,
	}, Options{
		OnPush: func(p Push) {
			pushed <- p
		},
	})
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer cli.Close("test finished")

	grant, err := cli.Authenticate(ctx, []byte("opaque-credentials"))
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if grant.DestID != 42 || grant.TTLSeconds != 1800 || string(grant.Opaque) != "opaque-session-ticket" {
		t.Fatalf("unexpected AuthGrant: %+v", grant)
	}
	status := cli.Status()
	if !status.Connected || status.DestID != 42 || status.AdmissionTTL != 1800 || status.ALPN != protocol.ALPN {
		t.Fatalf("unexpected Status after auth: %+v", status)
	}

	reply, err := cli.Request(ctx, 1, 2, []byte("streamed-service-request"))
	if err != nil {
		t.Fatalf("Request: %v", err)
	}
	if string(reply) != "raw-service-part1|part2" {
		t.Fatalf("Request reply = %q, want %q", reply, "raw-service-part1|part2")
	}

	_, err = cli.Request(ctx, 9, 9, []byte("missing-route"))
	var gwErr *GatewayError
	if !errors.As(err, &gwErr) || gwErr.Reason != "route not found" {
		t.Fatalf("expected GatewayError(route not found), got %v", err)
	}

	if err := cli.SendNoResponse(ctx, 1, 2, []byte("fire-and-forget")); err != nil {
		t.Fatalf("SendNoResponse: %v", err)
	}

	pong, err := cli.Ping(ctx, []byte("probe"))
	if err != nil || string(pong) != "probe" {
		t.Fatalf("Ping = %q, err=%v", pong, err)
	}

	select {
	case got := <-pushed:
		if len(got.Targets) != 2 || got.Targets[0] != 42 || got.Targets[1] != 99 || string(got.Payload) != "opaque-push-bytes" {
			t.Fatalf("unexpected Push: %+v", got)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for .peer push")
	}

	if err := <-serverDone; err != nil {
		t.Fatalf("server peer failed: %v", err)
	}
}

func serveProtocolPeer(ctx context.Context, listener *quic.Listener) error {
	conn, err := listener.Accept(ctx)
	if err != nil {
		return err
	}
	defer conn.CloseWithError(0, "done")

	if err := handleOneStream(ctx, conn, func(req *protocol.Frame) ([]*protocol.Frame, error) {
		if req.Header.DestKind != protocol.DestGateway || req.Header.RouteKey != protocol.ControlAuthRequest || string(req.Body) != "opaque-credentials" {
			return nil, errors.New("unexpected auth frame")
		}
		grant := make([]byte, 12+len("opaque-session-ticket"))
		binary.BigEndian.PutUint64(grant[0:8], 42)
		binary.BigEndian.PutUint32(grant[8:12], 1800)
		copy(grant[12:], "opaque-session-ticket")
		resp, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlAuthSuccess, protocol.ResponseRequired, protocol.FlagEOF, grant)
		return []*protocol.Frame{resp}, err
	}); err != nil {
		return err
	}

	if err := handleOneStream(ctx, conn, func(req *protocol.Frame) ([]*protocol.Frame, error) {
		if req.Header.DestKind != protocol.DestService || req.Header.Group != 1 || req.Header.RouteKey != 2 || string(req.Body) != "streamed-service-request" {
			return nil, errors.New("unexpected service request")
		}
		head, err := protocol.NewOpen(protocol.DestService, 1, 2, protocol.ResponseRequired, 0, []byte("raw-service-part1"))
		if err != nil {
			return nil, err
		}
		tail, err := protocol.NewData(protocol.FlagEOF, []byte("|part2"))
		if err != nil {
			return nil, err
		}
		return []*protocol.Frame{head, tail}, nil
	}); err != nil {
		return err
	}

	if err := handleOneStream(ctx, conn, func(_ *protocol.Frame) ([]*protocol.Frame, error) {
		resp, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlGatewayError, protocol.ResponseRequired, protocol.FlagEOF, []byte("route not found"))
		return []*protocol.Frame{resp}, err
	}); err != nil {
		return err
	}

	if err := handleOneStream(ctx, conn, func(req *protocol.Frame) ([]*protocol.Frame, error) {
		if req.Header.Response != protocol.ResponseNone || string(req.Body) != "fire-and-forget" {
			return nil, errors.New("unexpected no-response frame")
		}
		return nil, nil
	}); err != nil {
		return err
	}

	if err := handleOneStream(ctx, conn, func(req *protocol.Frame) ([]*protocol.Frame, error) {
		if req.Header.DestKind != protocol.DestGateway || req.Header.RouteKey != protocol.ControlPing {
			return nil, errors.New("unexpected ping frame")
		}
		resp, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlPong, protocol.ResponseRequired, protocol.FlagEOF, req.Body)
		return []*protocol.Frame{resp}, err
	}); err != nil {
		return err
	}

	pushStream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return err
	}
	body := make([]byte, 2+16+len("opaque-push-bytes"))
	binary.BigEndian.PutUint16(body[0:2], 2)
	binary.BigEndian.PutUint64(body[2:10], 42)
	binary.BigEndian.PutUint64(body[10:18], 99)
	copy(body[18:], "opaque-push-bytes")
	pushFrame, err := protocol.NewOpen(protocol.DestPeer, 0, 0, protocol.ResponseNone, protocol.FlagEOF, body)
	if err != nil {
		return err
	}
	if err := protocol.WriteFrame(pushStream, pushFrame); err != nil {
		return err
	}
	if err := pushStream.Close(); err != nil {
		return err
	}
	var reverse bytes.Buffer
	if _, err := reverse.ReadFrom(pushStream); err != nil || reverse.Len() != 0 {
		return errors.New("expected empty reverse FIN on .peer push stream")
	}
	return nil
}

func handleOneStream(ctx context.Context, conn *quic.Conn, fn func(*protocol.Frame) ([]*protocol.Frame, error)) error {
	stream, err := conn.AcceptStream(ctx)
	if err != nil {
		return err
	}
	req, err := protocol.ReadFrame(stream)
	if err != nil {
		return err
	}
	frames, err := fn(req)
	if err != nil {
		return err
	}
	for _, f := range frames {
		if err := protocol.WriteFrame(stream, f); err != nil {
			return err
		}
	}
	return stream.Close()
}

func startLoopbackQUICServer(t *testing.T) (*quic.Listener, string, *x509.CertPool) {
	t.Helper()
	return startLoopbackQUICServerAt(t, "127.0.0.1:0")
}

func startLoopbackQUICServerAt(t *testing.T, address string) (*quic.Listener, string, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.IPv6loopback},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)

	listener, err := quic.ListenAddr(address, &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		NextProtos:   []string{protocol.ALPN},
		MinVersion:   tls.VersionTLS13,
	}, &quic.Config{EnableDatagrams: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener, listener.Addr().String(), pool
}
