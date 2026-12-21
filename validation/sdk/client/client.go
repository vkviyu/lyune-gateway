// Package client connects Go applications to Lyune Gateway over QUIC using the
// "lyune/2" protocol.
//
// It handles the handshake, keep-alives, admission, service requests, pings and
// backend-initiated peer and multicast pushes. Applications choose the encoding of credentials and
// payloads.
//
// A Client is safe for concurrent use. Each outgoing request opens its own
// bidirectional stream on the shared connection.
package client

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

// DefaultMessageLimit caps aggregated responses and pushes. Incremental readers
// are limited only by frame size and the lifetime of the exchange.
const DefaultMessageLimit = 8 << 20

// Options configures buffered consumption and incoming push streams.
type Options struct {
	// OnPush receives a complete peer or multicast message in its own
	// goroutine. The callback must be safe for concurrent use.
	// Leave OnPush, OnPushStream and OnControl nil to handle incoming
	// streams directly with Conn().AcceptStream.
	OnPush func(Push)
	// OnPushStream takes precedence over OnPush. Consume the stream before
	// returning. Early return cancels the remaining push.
	OnPushStream func(*PushStream) error
	// OnControl receives gateway notices separately from application pushes.
	// Setting any inbound callback gives the client ownership of AcceptStream.
	OnControl func(Control)
	// MaxMessageBytes bounds each complete Request response and OnPush body.
	// A non-positive value selects DefaultMessageLimit.
	MaxMessageBytes int
	// OnError receives unexpected errors while reading or decoding a push stream.
	// If nil, the client silently drops malformed pushes.
	OnError func(error)
}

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

// Client manages a lyune/2 QUIC connection to the gateway. Multiple goroutines can
// share a Client. Call Close on logout or shutdown to release its resources.
type Client struct {
	conn            *quic.Conn
	target          string
	serverName      string
	connectedAt     time.Time
	onPush          func(Push)
	onControl       func(Control)
	onPushStream    func(*PushStream) error
	maxMessageBytes int
	onError         func(error)

	mu        sync.RWMutex
	destID    uint64
	ttl       uint32
	closedErr string
}

// New wraps an established QUIC connection. The target and serverName arguments supply
// metadata for Status.
func New(conn *quic.Conn, target, serverName string, opts Options) *Client {
	if opts.MaxMessageBytes <= 0 {
		opts.MaxMessageBytes = DefaultMessageLimit
	}
	c := &Client{
		onPushStream:    opts.OnPushStream,
		maxMessageBytes: opts.MaxMessageBytes,
		conn:            conn,
		target:          target,
		serverName:      serverName,
		connectedAt:     time.Now(),
		onPush:          opts.OnPush,
		onControl:       opts.OnControl,
		onError:         opts.OnError,
	}
	if opts.OnPush != nil || opts.OnPushStream != nil || opts.OnControl != nil {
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
