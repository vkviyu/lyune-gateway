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
	"github.com/vkviyu/lyune-gateway/validation/client-agent/sdk/wire"
)

const (
	DefaultDialTimeout       = 8 * time.Second
	DefaultExchangeTimeout   = 12 * time.Second
	DefaultNoResponseTimeout = 4 * time.Second
	DefaultKeepAlivePeriod   = 10 * time.Second
)

type DialConfig struct {
	Address            string
	ServerName         string
	RootCAs            *x509.CertPool
	InsecureSkipVerify bool
	Timeout            time.Duration
	KeepAlivePeriod    time.Duration
}

type Options struct {
	OnPush  func(Push)
	OnError func(error)
}

type Push struct {
	ReceivedAt time.Time
	Targets    []uint64
	Payload    []byte
}

type AuthGrant struct {
	DestID     uint64
	TTLSeconds uint32
	Opaque     []byte
}

type Status struct {
	Connected          bool
	Target             string
	ServerName         string
	ALPN               string
	LocalAddress       string
	RemoteAddress      string
	ConnectedAt        time.Time
	DestID             uint64
	AdmissionTTL       uint32
	ConnectionClosedBy string
}

type GatewayError struct {
	Reason string
}

func (e *GatewayError) Error() string {
	return e.Reason
}

// Client manages a native lyune/2 over QUIC connection to Lyune Gateway.
// It handles connection lifecycle, Gateway control-plane authentication,
// request/response and fire-and-forget service streams, and server-initiated
// .peer push delivery without coupling to any application payload encoding.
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
		NextProtos:         []string{wire.ALPN},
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

func Dial(ctx context.Context, cfg DialConfig, opts Options) (*Client, error) {
	conn, err := DialConn(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return New(conn, cfg.Address, cfg.ServerName, opts), nil
}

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

func (c *Client) Conn() *quic.Conn {
	return c.conn
}

func (c *Client) ActiveConn() (*quic.Conn, error) {
	select {
	case <-c.conn.Context().Done():
		return nil, fmt.Errorf("QUIC connection is closed: %w", context.Cause(c.conn.Context()))
	default:
		return c.conn, nil
	}
}

func (c *Client) Authenticate(ctx context.Context, credentials []byte) (AuthGrant, error) {
	request, err := wire.NewOpen(wire.DestGateway, 0, wire.ControlAuthRequest, wire.ResponseRequired, wire.FlagEOF, credentials)
	if err != nil {
		return AuthGrant{}, err
	}
	response, err := c.Exchange(ctx, request)
	if err != nil {
		return AuthGrant{}, err
	}
	if response.Header.Type != wire.FrameOpen || response.Header.DestKind != wire.DestGateway {
		return AuthGrant{}, errors.New("gateway returned an invalid authentication response")
	}
	switch response.Header.RouteKey {
	case wire.ControlAuthFailure:
		return AuthGrant{}, fmt.Errorf("authentication rejected: %s", response.Body)
	case wire.ControlGatewayError:
		return AuthGrant{}, &GatewayError{Reason: string(response.Body)}
	case wire.ControlAuthSuccess:
	default:
		return AuthGrant{}, fmt.Errorf("unexpected authentication control type 0x%02x", response.Header.RouteKey)
	}

	destID, ttl, opaque, err := wire.ParseAuthGrant(response.Body)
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

func (c *Client) Request(parent context.Context, group, routeKey uint8, body []byte) ([]byte, error) {
	request, err := wire.NewOpen(wire.DestService, group, routeKey, wire.ResponseRequired, wire.FlagEOF, body)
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
	if header.DestKind == wire.DestGateway && header.RouteKey == wire.ControlGatewayError {
		return nil, &GatewayError{Reason: string(responseBody)}
	}
	if header.DestKind != wire.DestService {
		return nil, errors.New("gateway returned an invalid service response")
	}
	return responseBody, nil
}

func (c *Client) SendNoResponse(parent context.Context, group, routeKey uint8, body []byte) error {
	request, err := wire.NewOpen(wire.DestService, group, routeKey, wire.ResponseNone, wire.FlagEOF, body)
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

func (c *Client) Ping(ctx context.Context, payload []byte) ([]byte, error) {
	request, err := wire.NewOpen(wire.DestGateway, 0, wire.ControlPing, wire.ResponseRequired, wire.FlagEOF, payload)
	if err != nil {
		return nil, err
	}
	response, err := c.Exchange(ctx, request)
	if err != nil {
		return nil, err
	}
	if response.Header.DestKind == wire.DestGateway && response.Header.RouteKey == wire.ControlGatewayError {
		return nil, &GatewayError{Reason: string(response.Body)}
	}
	if response.Header.DestKind != wire.DestGateway || response.Header.RouteKey != wire.ControlPong {
		return nil, errors.New("gateway returned an invalid pong frame")
	}
	return response.Body, nil
}

func (c *Client) Exchange(parent context.Context, request *wire.Frame) (*wire.Frame, error) {
	ctx, cancel := c.withDefaultTimeout(parent, DefaultExchangeTimeout)
	defer cancel()
	stream, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("open QUIC stream: %w", err)
	}
	return ExchangeOnStream(ctx, stream, request)
}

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

func (c *Client) Close(reason string) {
	_ = c.conn.CloseWithError(0, reason)
	c.mu.Lock()
	c.closedErr = reason
	c.mu.Unlock()
}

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

// ReadPeerPush decodes one Gateway-initiated .peer push frame from r.
func ReadPeerPush(r io.Reader) (Push, error) {
	frame, err := wire.ReadFrame(r)
	if err != nil {
		return Push{}, err
	}
	if frame.Header.Type != wire.FrameOpen || frame.Header.DestKind != wire.DestPeer || !frame.Header.Flags.IsEOF() {
		return Push{}, errors.New("expected one-shot .peer OPEN push frame")
	}
	targets, payload, err := wire.ParseTargetList(frame.Body)
	if err != nil {
		return Push{}, fmt.Errorf("parse .peer target list: %w", err)
	}
	return Push{
		ReceivedAt: time.Now().UTC(),
		Targets:    targets,
		Payload:    append([]byte(nil), payload...),
	}, nil
}
