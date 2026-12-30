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
// both are supplied. A TLS verification error never triggers fallback.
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
	c, _, err := dial(ctx, cfg, opts, false)
	return c, err
}

func dial(ctx context.Context, cfg DialConfig, opts Options, retry bool) (*Client, *QUICRetry, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if cfg.Address == "" && cfg.WSS == nil {
		return nil, nil, errors.New("a QUIC address or WSS endpoint is required")
	}
	cfg = cfg.withDefaults()
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	var endpoint wss.Endpoint
	if cfg.WSS != nil {
		var err error
		endpoint, err = wss.ParseEndpoint(cfg.WSS.URL, cfg.WSS.Origin, cfg.ServerName)
		if err != nil {
			return nil, nil, err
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
		first := cfg.openQUIC(attempt)
		if first.err == nil || ctx.Err() != nil || cfg.WSS == nil || !IsReachabilityError(first.err) {
			c, err := first.client(ctx, opts)
			return c, nil, err
		}
		failedQUIC = first.err
		if retry {
			return raceFallback(ctx, cfg, endpoint, opts, failedQUIC)
		}
	}
	c, err := cfg.openWSS(ctx, endpoint, failedQUIC).client(ctx, opts)
	if err != nil && failedQUIC != nil {
		err = &DialError{QUIC: failedQUIC, WSS: err}
	}
	return c, nil, err
}

// A handshake has no application callbacks until the caller selects it.
type handshake struct {
	conn   transportSession
	status Status
	err    error
}

func (h handshake) client(ctx context.Context, opts Options) (*Client, error) {
	if err := ctx.Err(); err != nil {
		h.discard()
		return nil, err
	}
	if h.err != nil {
		return nil, h.err
	}
	return newClient(h.conn, h.status, opts), nil
}

func (h handshake) discard() {
	if h.conn != nil {
		h.conn.close("dial canceled")
	}
}

func (cfg DialConfig) openQUIC(ctx context.Context) handshake {
	conn, err := connectQUIC(ctx, cfg)
	if err != nil {
		return handshake{err: err}
	}
	name := cfg.ServerName
	if name == "" {
		name, _, _ = net.SplitHostPort(cfg.Address)
	}
	return handshake{conn: quicSession{conn}, status: Status{Target: cfg.Address, ServerName: name, Transport: TransportQUIC}}
}

func (cfg DialConfig) openWSS(ctx context.Context, endpoint wss.Endpoint, failedQUIC error) handshake {
	conn, err := endpoint.Dial(ctx, cfg.tlsConfig(), wss.Config{KeepAlivePeriod: cfg.KeepAlivePeriod})
	if err != nil {
		return handshake{err: err}
	}
	status := Status{Target: endpoint.URL, ServerName: endpoint.ServerName, Transport: TransportWSS}
	if failedQUIC != nil {
		status.FallbackReason = failedQUIC.Error()
	}
	return handshake{conn: wssSession{conn}, status: status}
}

// IsReachabilityError reports whether a single failed dial is eligible for
// transport fallback. Caller cancellation, TLS, ALPN, protocol failures and
// explicit peer refusals must remain visible even with a secondary endpoint.
func IsReachabilityError(err error) bool {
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
