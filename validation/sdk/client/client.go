// Package client connects Go applications to Lyune Gateway over QUIC using the
// "lyune/2" protocol.
//
// It handles the handshake, keep-alives, admission, service requests, pings and
// backend-initiated .peer pushes. Applications choose the encoding of credentials and
// payloads.
//
// A Client is safe for concurrent use. Each outgoing request opens its own
// bidirectional stream on the shared connection.
package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	// DefaultDialTimeout is the handshake timeout when DialConfig.Timeout is zero
	// or negative.
	DefaultDialTimeout = 8 * time.Second
	// DefaultExchangeTimeout applies to Authenticate, Request, Ping and Exchange
	// when the caller's context has no deadline.
	DefaultExchangeTimeout = 12 * time.Second
	// DefaultNoResponseTimeout is how long SendNoResponse waits for the gateway's
	// empty FIN when the caller's context has no deadline.
	DefaultNoResponseTimeout = 4 * time.Second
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

// Options configures callbacks for incoming push streams.
type Options struct {
	// OnPush receives each decoded .peer push in its own goroutine. The callback
	// must be safe for concurrent use. The client closes the send side with an
	// empty FIN when the callback returns.
	//
	// Leave OnPush nil to accept gateway-initiated streams yourself with
	// Conn().AcceptStream.
	OnPush func(Push)
	// OnError receives unexpected errors while reading or decoding a push stream.
	// If nil, the client silently drops malformed pushes.
	OnError func(error)
}

// Push is a backend message delivered to the client on a gateway-initiated .peer
// stream.
type Push struct {
	// ReceivedAt is the UTC time when the client finished decoding the push.
	ReceivedAt time.Time
	// Targets lists the destination IDs decoded from the push body's target-list
	// prefix.
	Targets []uint64
	// Payload is a copy of the application data following the target list. The
	// caller may retain it.
	Payload []byte
}

// AuthGrant holds the result of successful gateway admission.
type AuthGrant = protocol.AuthGrant

// Status is a snapshot of the client's connection and admission state.
type Status struct {
	// Connected reports whether the underlying QUIC connection is active.
	Connected bool
	// Target is the gateway address supplied when dialing.
	Target string
	// ServerName is the TLS server name used for the handshake.
	ServerName string
	// ALPN is the protocol negotiated during the TLS handshake, normally "lyune/2".
	ALPN string
	// LocalAddress is the local UDP address while connected.
	LocalAddress string
	// RemoteAddress is the gateway's UDP address while connected.
	RemoteAddress string
	// ConnectedAt records when the Client was created.
	ConnectedAt time.Time
	// DestID is the destination ID from the last successful authentication. It is
	// zero before admission.
	DestID uint64
	// AdmissionTTL is the lease duration in seconds from the last successful
	// authentication. It is zero before admission.
	AdmissionTTL uint32
	// ConnectionClosedBy records the local close reason or the underlying QUIC
	// error.
	ConnectionClosedBy string
}

// GatewayError carries the reason for a ControlGatewayError (0xF0) response. The
// gateway can reject an exchange for a missing route, missing admission, an exhausted
// quota or an unavailable backend.
//
// Use errors.As to identify this stream-level rejection. Subsequent requests can reuse
// the connection.
type GatewayError struct {
	Reason string
}

func (e *GatewayError) Error() string {
	return e.Reason
}

// Client manages a lyune/2 QUIC connection to the gateway. Multiple goroutines can
// share a Client. Call Close on logout or shutdown to release its resources.
type Client struct {
	conn        *quic.Conn
	target      string
	serverName  string
	connectedAt time.Time
	onPush      func(Push)
	onError     func(error)

	mu        sync.RWMutex
	destID    uint64
	ttl       uint32
	closedErr string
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

// New wraps an established QUIC connection. The target and serverName arguments supply
// metadata for Status.
func New(conn *quic.Conn, target, serverName string, opts Options) *Client {
	c := &Client{
		conn:        conn,
		target:      target,
		serverName:  serverName,
		connectedAt: time.Now(),
		onPush:      opts.OnPush,
		onError:     opts.OnError,
	}
	if opts.OnPush != nil {
		go c.acceptPushes()
	}
	return c
}

// Conn returns the underlying QUIC connection for direct stream or datagram access.
func (c *Client) Conn() *quic.Conn {
	return c.conn
}

// ActiveConn returns the underlying connection while it is active. After it closes, the
// returned error wraps the cause.
func (c *Client) ActiveConn() (*quic.Conn, error) {
	select {
	case <-c.conn.Context().Done():
		return nil, fmt.Errorf("QUIC connection is closed: %w", context.Cause(c.conn.Context()))
	default:
		return c.conn, nil
	}
}

// Authenticate sends the opaque credentials in a single ControlAuthRequest (0x10) frame
// on a new bidirectional stream. The frame body is limited to protocol.MaxBodySize
// bytes.
//
// Success records the destination ID and admission TTL in Status and returns the grant
// with the backend's application data. ControlAuthFailure returns an error with the
// rejection reason. ControlGatewayError returns a *GatewayError.
func (c *Client) Authenticate(ctx context.Context, credentials []byte) (AuthGrant, error) {
	request, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlAuthRequest, protocol.ResponseRequired, protocol.FlagEOF, credentials)
	if err != nil {
		return AuthGrant{}, err
	}
	response, err := c.Exchange(ctx, request)
	if err != nil {
		return AuthGrant{}, err
	}
	if response.Header.Type != protocol.FrameOpen || response.Header.DestKind != protocol.DestGateway {
		return AuthGrant{}, errors.New("gateway returned an invalid authentication response")
	}
	switch response.Header.RouteKey {
	case protocol.ControlAuthFailure:
		return AuthGrant{}, fmt.Errorf("authentication rejected: %s", response.Body)
	case protocol.ControlGatewayError:
		return AuthGrant{}, &GatewayError{Reason: string(response.Body)}
	case protocol.ControlAuthSuccess:
	default:
		return AuthGrant{}, fmt.Errorf("unexpected authentication control type 0x%02x", response.Header.RouteKey)
	}

	destID, ttl, opaque, err := protocol.ParseAuthGrant(response.Body)
	if err != nil {
		return AuthGrant{}, fmt.Errorf("parse auth grant: %w", err)
	}
	c.mu.Lock()
	c.destID = destID
	c.ttl = ttl
	c.mu.Unlock()
	return AuthGrant{
		DestID:     destID,
		TTLSeconds: ttl,
		Opaque:     append([]byte(nil), opaque...),
	}, nil
}

// Request sends body to the service route (group, routeKey) in one OPEN frame with
// FlagEOF. The request body is limited to protocol.MaxBodySize bytes. For a fragmented
// upload, open a stream with Conn().OpenStreamSync and write the OPEN and DATA frames
// directly.
//
// Request returns the complete response body, joining any DATA frames after the opening
// frame. A response can therefore exceed the single-frame size limit. A remote
// STOP_SENDING ends the upload while still allowing the response to be read. A gateway
// rejection returns a *GatewayError.
//
// If parent has no deadline, Request uses DefaultExchangeTimeout.
func (c *Client) Request(parent context.Context, group, routeKey uint8, body []byte) ([]byte, error) {
	request, err := protocol.NewOpen(protocol.DestService, group, routeKey, protocol.ResponseRequired, protocol.FlagEOF, body)
	if err != nil {
		return nil, err
	}
	ctx, cancel := c.withDefaultTimeout(parent, DefaultExchangeTimeout)
	defer cancel()
	stream, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("open QUIC stream: %w", err)
	}
	header, responseBody, err := ExchangeStreamBody(ctx, stream, request)
	if err != nil {
		return nil, err
	}
	if header.DestKind == protocol.DestGateway && header.RouteKey == protocol.ControlGatewayError {
		return nil, &GatewayError{Reason: string(responseBody)}
	}
	if header.DestKind != protocol.DestService {
		return nil, errors.New("gateway returned an invalid service response")
	}
	return responseBody, nil
}

// SendNoResponse sends a ResponseNone request to the service route (group, routeKey),
// for example a typing notification.
//
// A nil error means the gateway accepted the request for forwarding and returned an
// empty FIN. Backend processing may still be in progress. An admission, route or quota
// rejection returns a *GatewayError.
func (c *Client) SendNoResponse(parent context.Context, group, routeKey uint8, body []byte) error {
	request, err := protocol.NewOpen(protocol.DestService, group, routeKey, protocol.ResponseNone, protocol.FlagEOF, body)
	if err != nil {
		return err
	}
	ctx, cancel := c.withDefaultTimeout(parent, DefaultNoResponseTimeout)
	defer cancel()
	stream, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return fmt.Errorf("open no-response stream: %w", err)
	}
	return SendNoResponseOnStream(ctx, stream, request)
}

// Ping sends ControlPing (0x02) and returns the payload echoed by ControlPong (0x03).
// Callers can time the exchange to measure application-level round-trip latency.
func (c *Client) Ping(ctx context.Context, payload []byte) ([]byte, error) {
	request, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlPing, protocol.ResponseRequired, protocol.FlagEOF, payload)
	if err != nil {
		return nil, err
	}
	response, err := c.Exchange(ctx, request)
	if err != nil {
		return nil, err
	}
	if response.Header.DestKind == protocol.DestGateway && response.Header.RouteKey == protocol.ControlGatewayError {
		return nil, &GatewayError{Reason: string(response.Body)}
	}
	if response.Header.DestKind != protocol.DestGateway || response.Header.RouteKey != protocol.ControlPong {
		return nil, errors.New("gateway returned an invalid pong frame")
	}
	return response.Body, nil
}

// Exchange sends one request frame on a new bidirectional stream and returns a single
// response frame carrying FlagEOF. Use it for custom control frames or to inspect the
// response header.
func (c *Client) Exchange(parent context.Context, request *protocol.Frame) (*protocol.Frame, error) {
	ctx, cancel := c.withDefaultTimeout(parent, DefaultExchangeTimeout)
	defer cancel()
	stream, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("open QUIC stream: %w", err)
	}
	return ExchangeOnStream(ctx, stream, request)
}

// Status returns a concurrency-safe snapshot of the connection, negotiated protocol,
// local and remote addresses, and admission state.
func (c *Client) Status() Status {
	c.mu.RLock()
	closedErr := c.closedErr
	destID := c.destID
	ttl := c.ttl
	c.mu.RUnlock()

	status := Status{
		Target:       c.target,
		ServerName:   c.serverName,
		ConnectedAt:  c.connectedAt,
		DestID:       destID,
		AdmissionTTL: ttl,
	}
	select {
	case <-c.conn.Context().Done():
		if closedErr == "" {
			closedErr = fmt.Sprint(context.Cause(c.conn.Context()))
		}
		status.ConnectionClosedBy = closedErr
		return status
	default:
		state := c.conn.ConnectionState()
		status.Connected = true
		status.ALPN = state.TLS.NegotiatedProtocol
		status.LocalAddress = c.conn.LocalAddr().String()
		status.RemoteAddress = c.conn.RemoteAddr().String()
		status.ConnectionClosedBy = closedErr
		return status
	}
}

// Close closes the QUIC connection with application error code 0 and the supplied
// reason. It unblocks pending stream operations and signals Closed. It is safe to call
// Close more than once.
func (c *Client) Close(reason string) {
	_ = c.conn.CloseWithError(0, reason)
	c.mu.Lock()
	c.closedErr = reason
	c.mu.Unlock()
}

// Closed returns a channel that closes when the underlying QUIC connection ends,
// including on local close, idle timeout or peer disconnect.
func (c *Client) Closed() <-chan struct{} {
	return c.conn.Context().Done()
}

func (c *Client) withDefaultTimeout(parent context.Context, fallback time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := parent.Deadline(); ok {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, fallback)
}

func (c *Client) acceptPushes() {
	for {
		stream, err := c.conn.AcceptStream(c.conn.Context())
		if err != nil {
			c.mu.Lock()
			if c.closedErr == "" {
				c.closedErr = fmt.Sprint(context.Cause(c.conn.Context()))
			}
			c.mu.Unlock()
			return
		}
		go c.readPushStream(stream)
	}
}

func (c *Client) readPushStream(stream *quic.Stream) {
	defer stream.Close()
	push, err := ReadPeerPush(stream)
	if err != nil {
		if !errors.Is(err, io.EOF) && c.onError != nil {
			c.onError(fmt.Errorf("read .peer push stream: %w", err))
		}
		return
	}
	c.onPush(push)
}

// ReadPeerPush reads a single .peer OPEN frame carrying FlagEOF from a
// gateway-initiated stream and decodes its target list and payload.
//
// Callers accepting streams through Conn().AcceptStream should close the send side with
// an empty FIN after the read. The protocol reserves that direction for the FIN alone.
func ReadPeerPush(r io.Reader) (Push, error) {
	frame, err := protocol.ReadFrame(r)
	if err != nil {
		return Push{}, err
	}
	if frame.Header.Type != protocol.FrameOpen || frame.Header.DestKind != protocol.DestPeer || !frame.Header.Flags.IsEOF() {
		return Push{}, errors.New("expected one-shot .peer OPEN push frame")
	}
	targets, payload, err := protocol.ParseTargetList(frame.Body)
	if err != nil {
		return Push{}, fmt.Errorf("parse .peer target list: %w", err)
	}
	return Push{
		ReceivedAt: time.Now().UTC(),
		Targets:    targets,
		Payload:    append([]byte(nil), payload...),
	}, nil
}
