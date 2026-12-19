package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	// DefaultDialTimeout is the handshake timeout when DialConfig.Timeout is zero
	// or negative.
	DefaultDialTimeout = 8 * time.Second
	// DefaultKeepAlivePeriod is the QUIC keep-alive interval when
	// DialConfig.KeepAlivePeriod is zero or negative.
	DefaultKeepAlivePeriod = 10 * time.Second
)

// DialConfig specifies the gateway address and the QUIC and TLS settings.
type DialConfig struct {
	// Address is the gateway's UDP address in host:port form, for example
	// "127.0.0.1:8443" or "gw.example.com:8443".
	Address string
	// ServerName is the TLS server name. The gateway uses SNI to select the realm.
	// Certificate verification checks this name against the certificate's subject
	// alternative names.
	ServerName string
	// RootCAs contains the roots used to verify the gateway certificate. A nil pool
	// uses the system roots.
	RootCAs *x509.CertPool
	// InsecureSkipVerify disables certificate chain and hostname verification. Use
	// it only for local development with a self-signed certificate.
	InsecureSkipVerify bool
	// Timeout limits the QUIC and TLS 1.3 handshake. A zero or negative value uses
	// DefaultDialTimeout.
	Timeout time.Duration
	// KeepAlivePeriod sets the QUIC keep-alive interval for idle connections. A
	// zero or negative value uses DefaultKeepAlivePeriod.
	KeepAlivePeriod time.Duration
}

// DialConn opens a QUIC connection with TLS 1.3, protocol.ALPN, datagram support and
// keep-alives. Use it to manage streams directly, or use Dial to obtain a Client.
func DialConn(ctx context.Context, cfg DialConfig) (*quic.Conn, error) {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultDialTimeout
	}
	keepAlive := cfg.KeepAlivePeriod
	if keepAlive <= 0 {
		keepAlive = DefaultKeepAlivePeriod
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	conn, err := quic.DialAddr(dialCtx, cfg.Address, &tls.Config{
		ServerName:         cfg.ServerName,
		RootCAs:            cfg.RootCAs,
		NextProtos:         []string{protocol.ALPN},
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: cfg.InsecureSkipVerify,
	}, &quic.Config{
		EnableDatagrams: true,
		KeepAlivePeriod: keepAlive,
	})
	if err != nil {
		return nil, fmt.Errorf("QUIC dial %s: %w", cfg.Address, err)
	}
	return conn, nil
}

// Dial connects to the gateway and returns a Client ready for authentication or service
// calls. If opts.OnPush is set, the client also starts accepting .peer streams.
func Dial(ctx context.Context, cfg DialConfig, opts Options) (*Client, error) {
	conn, err := DialConn(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return New(conn, cfg.Address, cfg.ServerName, opts), nil
}
