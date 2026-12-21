// Package client connects Go applications to Lyune Gateway over Raw QUIC
// or secure WebSockets. Each call uses an independent bidirectional stream.
// Credentials and service payloads remain opaque application bytes.
package client

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// DefaultMessageLimit caps aggregated responses and pushes. Incremental readers
// are limited only by frame size and the lifetime of the exchange.
const DefaultMessageLimit = 8 << 20

// Options configures buffered consumption and incoming push streams.
type Options struct {
	// OnPush receives a complete peer or multicast message in its own
	// goroutine. The callback must be safe for concurrent use.
	// Leave all three incoming handlers nil to use Client.AcceptStream.
	OnPush func(Push)
	// OnPushStream takes precedence over OnPush. Consume the stream before
	// returning. Early return cancels the remaining push.
	OnPushStream func(*PushStream) error
	// OnControl receives gateway notices separately from application pushes.
	OnControl func(Control)
	// MaxMessageBytes bounds each complete Request response and OnPush body.
	// A non-positive value selects DefaultMessageLimit.
	MaxMessageBytes int
	// OnError receives unexpected errors while reading or decoding a push stream.
	OnError func(error)
}

// Status is a snapshot of the client's connection and admission state.
type Status struct {
	Connected bool
	Transport Transport
	// FallbackReason is set only after QUIC failed and WSS connected.
	FallbackReason string
	// Target is the active UDP address or normalized wss:// URL.
	Target     string
	ServerName string
	// ALPN is the actual TLS negotiation. Subprotocol is set only on WSS.
	ALPN          string
	Subprotocol   string
	LocalAddress  string
	RemoteAddress string
	ConnectedAt   time.Time
	// DestID and AdmissionTTL (seconds) are zero before authentication.
	DestID             uint64
	AdmissionTTL       uint32
	ConnectionClosedBy string
}

// Client owns one connection. A successful dial never migrates, reconnects
// or replays requests. Call Close on logout or shutdown.
type Client struct {
	conn            transportSession
	status          Status
	onPush          func(Push)
	onControl       func(Control)
	onPushStream    func(*PushStream) error
	maxMessageBytes int
	onError         func(error)
	closeOnce       sync.Once
	mu              sync.RWMutex
}

// New wraps an established QUIC connection. The target and serverName arguments
// supply metadata for Status.
func New(conn *quic.Conn, target, serverName string, opts Options) *Client {
	return newClient(quicSession{conn}, Status{Target: target, ServerName: serverName, Transport: TransportQUIC}, opts)
}

func newClient(conn transportSession, status Status, opts Options) *Client {
	if opts.MaxMessageBytes <= 0 {
		opts.MaxMessageBytes = DefaultMessageLimit
	}
	status.ConnectedAt = time.Now()
	status.ALPN = conn.ALPN()
	if status.Transport == TransportWSS {
		status.Subprotocol = protocol.WSSSubprotocol
	}
	status.LocalAddress = conn.LocalAddr().String()
	status.RemoteAddress = conn.RemoteAddr().String()
	c := &Client{conn: conn, status: status, onPush: opts.OnPush, onControl: opts.OnControl,
		onPushStream: opts.OnPushStream, maxMessageBytes: opts.MaxMessageBytes, onError: opts.OnError}
	if c.handlesIncoming() {
		go c.acceptPushes()
	}
	return c
}

func (c *Client) handlesIncoming() bool {
	return c.onPush != nil || c.onPushStream != nil || c.onControl != nil
}

// Transport reports the established binding for the lifetime of this Client.
func (c *Client) Transport() Transport { return c.status.Transport }

// Conn exposes the raw QUIC connection, or nil on WSS. Use OpenBidiStream,
// AcceptStream and the datagram methods for portable I/O.
func (c *Client) Conn() *quic.Conn {
	if q, ok := c.conn.(quicSession); ok {
		return q.Conn
	}
	return nil
}

// ActiveConn returns an active raw QUIC connection, or ErrNotQUIC for WSS.
func (c *Client) ActiveConn() (*quic.Conn, error) {
	conn := c.Conn()
	if conn == nil {
		return nil, ErrNotQUIC
	}
	if err := context.Cause(conn.Context()); err != nil {
		return nil, fmt.Errorf("QUIC connection is closed: %w", err)
	}
	return conn, nil
}

// Status returns a concurrency-safe snapshot including the selected endpoint.
func (c *Client) Status() Status {
	c.mu.RLock()
	status := c.status
	c.mu.RUnlock()
	if err := c.CloseCause(); err != nil {
		if status.ConnectionClosedBy == "" {
			status.ConnectionClosedBy = err.Error()
		}
	} else {
		status.Connected = true
	}
	return status
}

// Close terminates the connection and wakes pending operations. It is idempotent.
func (c *Client) Close(reason string) {
	c.closeOnce.Do(func() {
		if c.CloseCause() != nil {
			return
		}
		c.mu.Lock()
		c.status.ConnectionClosedBy = reason
		c.mu.Unlock()
		c.conn.close(reason)
	})
}

// Closed is closed when the session ends for any reason.
func (c *Client) Closed() <-chan struct{} { return c.conn.Context().Done() }

// CloseCause returns nil while connected. After Closed, check errors.Is
// for ErrKicked or ErrRedirected and errors.As for the transport error.
func (c *Client) CloseCause() error { return classifyClose(context.Cause(c.conn.Context())) }
