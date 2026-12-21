package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"syscall"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/wss"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	DefaultDialTimeout        = 8 * time.Second
	DefaultKeepAlivePeriod    = 10 * time.Second
	DefaultQUICAttemptTimeout = 1500 * time.Millisecond
)

// WSSConfig specifies a secure WebSocket endpoint. A bare wss://host[:port]
// receives the standard /lyune/v2 path. Leave Origin empty only if the
// listener allows native clients to omit it.
type WSSConfig struct {
	URL    string
	Origin string
}

// DialConfig selects QUIC with Address, WSS with WSS, or QUIC first when
// both are supplied. Neither transport is tried after a TLS verification error.
type DialConfig struct {
	// Address is the QUIC endpoint in host:port form.
	Address string
	WSS     *WSSConfig
	// ServerName selects the realm and TLS identity on both transports. For
	// WSS it also sets HTTP Host. Supply a DNS name when the URL uses an IP.
	ServerName string
	RootCAs    *x509.CertPool
	// InsecureSkipVerify is for local development only. Prefer a trusted CA.
	InsecureSkipVerify bool
	// Timeout covers the whole dial, including resolution and fallback.
	// The earlier of this deadline and the caller's context wins.
	Timeout time.Duration
	// QUICAttemptTimeout bounds the first attempt only in dual-endpoint mode.
	// Zero selects min(1.5s, half of the remaining dial budget).
	QUICAttemptTimeout time.Duration
	// KeepAlivePeriod controls QUIC keep-alive and WebSocket ping intervals.
	// Non-positive values select DefaultKeepAlivePeriod.
	KeepAlivePeriod time.Duration
}

func (cfg DialConfig) withDefaults() DialConfig {
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultDialTimeout
	}
	if cfg.KeepAlivePeriod <= 0 {
		cfg.KeepAlivePeriod = DefaultKeepAlivePeriod
	}
	return cfg
}

func (cfg DialConfig) tlsConfig() *tls.Config {
	return &tls.Config{
		ServerName: cfg.ServerName, RootCAs: cfg.RootCAs,
		MinVersion: tls.VersionTLS13, InsecureSkipVerify: cfg.InsecureSkipVerify,
	}
}

// DialError preserves both network errors when neither attempt connected.
type DialError struct{ QUIC, WSS error }

func (e *DialError) Error() string {
	return fmt.Sprintf("QUIC failed (%v), WSS fallback failed (%v)", e.QUIC, e.WSS)
}
func (e *DialError) Unwrap() []error { return []error{e.QUIC, e.WSS} }

// Dial returns a connected, unauthenticated client. Automatic fallback only
// applies to reachability errors during the initial handshake. A new dial and
// authentication are required after an established session disconnects.
func Dial(ctx context.Context, cfg DialConfig, opts Options) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.Address == "" && cfg.WSS == nil {
		return nil, errors.New("a QUIC address or WSS endpoint is required")
	}
	cfg = cfg.withDefaults()
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	var endpoint wss.Endpoint
	if cfg.WSS != nil {
		var err error
		endpoint, err = wss.ParseEndpoint(cfg.WSS.URL, cfg.WSS.Origin, cfg.ServerName)
		if err != nil {
			return nil, err
		}
	}
	var failedQUIC error
	if cfg.Address != "" {
		attempt := ctx
		if cfg.WSS != nil {
			limit := cfg.QUICAttemptTimeout
			if limit <= 0 {
				until, _ := ctx.Deadline()
				limit = min(DefaultQUICAttemptTimeout, time.Until(until)/2)
			}
			var stop context.CancelFunc
			attempt, stop = context.WithTimeout(ctx, limit)
			defer stop()
		}
		raw, err := connectQUIC(attempt, cfg)
		if err == nil {
			if ctx.Err() != nil {
				_ = raw.CloseWithError(0, "dial canceled")
				return nil, ctx.Err()
			}
			name := cfg.ServerName
			if name == "" {
				name, _, _ = net.SplitHostPort(cfg.Address)
			}
			return New(raw, cfg.Address, name, opts), nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if cfg.WSS == nil || !canFallback(err) {
			return nil, err
		}
		failedQUIC = err
	}
	conn, err := endpoint.Dial(ctx, cfg.tlsConfig(), wss.Config{KeepAlivePeriod: cfg.KeepAlivePeriod})
	if err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		if failedQUIC != nil {
			return nil, &DialError{QUIC: failedQUIC, WSS: err}
		}
		return nil, err
	}
	status := Status{Target: endpoint.URL, ServerName: endpoint.ServerName, Transport: TransportWSS}
	if failedQUIC != nil {
		status.FallbackReason = failedQUIC.Error()
	}
	return newClient(wssSession{conn}, status, opts), nil
}

// Keep this allowlist narrow. Peer refusal, TLS, ALPN and protocol errors
// must remain visible to the caller, even if a secondary endpoint is set.
func canFallback(err error) bool {
	var transport *quic.TransportError
	var application *quic.ApplicationError
	var cert *tls.CertificateVerificationError
	if errors.Is(err, context.Canceled) || errors.As(err, &transport) || errors.As(err, &application) || errors.As(err, &cert) {
		return false
	}
	var dns *net.DNSError
	var timeout net.Error
	if errors.As(err, &dns) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout() {
		return true
	}
	for _, cause := range []syscall.Errno{syscall.ENETUNREACH, syscall.EHOSTUNREACH, syscall.ECONNREFUSED, syscall.EAFNOSUPPORT, syscall.EPROTONOSUPPORT, syscall.EACCES, syscall.EPERM} {
		if errors.Is(err, cause) {
			return true
		}
	}
	return false
}

// DialConn always returns a raw QUIC connection. Use Dial for fallback.
func DialConn(ctx context.Context, cfg DialConfig) (*quic.Conn, error) {
	cfg = cfg.withDefaults()
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	return connectQUIC(ctx, cfg)
}

func connectQUIC(ctx context.Context, cfg DialConfig) (*quic.Conn, error) {
	tlsConfig := cfg.tlsConfig()
	tlsConfig.NextProtos = []string{protocol.ALPN}
	conn, err := dialQUIC(ctx, cfg.Address, tlsConfig, &quic.Config{EnableDatagrams: true, KeepAlivePeriod: cfg.KeepAlivePeriod})
	if err != nil {
		return nil, fmt.Errorf("QUIC dial %s: %w", cfg.Address, err)
	}
	return conn, nil
}
