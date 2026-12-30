package wss

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	maxStreams        = 64 // per initiator
	maxDataRecords    = 128
	maxControlReserve = 2 * maxStreams
	maxDatagrams      = 64
	maxDatagramBytes  = 1200
	writeTimeout      = 8 * time.Second
)

var (
	ErrQueueFull        = errors.New("WSS send queue full")
	ErrSlowReader       = errors.New("WSS unread stream buffer limit exceeded")
	ErrDatagramTooLarge = errors.New("WSS datagram exceeds 1200 bytes")
)

// CloseError preserves the gateway's application close code.
type CloseError = websocket.CloseError

type Config struct {
	KeepAlivePeriod time.Duration
}

// A single reader demultiplexes records. A single writer preserves enqueue
// order. The mutex never spans socket I/O, application callbacks or waits.
type Conn struct {
	ws        *websocket.Conn
	ctx       context.Context
	cancel    context.CancelCauseFunc
	out       chan []byte
	incoming  chan *Stream
	datagrams chan []byte
	keepAlive time.Duration

	mu                     sync.Mutex
	streams                map[uint64]*Stream
	nextClient, nextServer uint64
	firstOpening           uint64
	opening                openProgress
	localCount, peerCount  int
	unread                 int
	space                  notifier
}

func newConn(ws *websocket.Conn, cfg Config) *Conn {
	ctx, cancel := context.WithCancelCause(context.Background())
	c := &Conn{
		ws: ws, ctx: ctx, cancel: cancel,
		out:      make(chan []byte, maxDataRecords+maxControlReserve),
		incoming: make(chan *Stream, maxStreams), datagrams: make(chan []byte, maxDatagrams),
		streams: make(map[uint64]*Stream), nextServer: 1, keepAlive: cfg.KeepAlivePeriod,
	}
	ws.SetReadLimit(protocol.WSSHeaderSize + protocol.WSSMaxPayload)
	// Termination must wake the socket reader even when an idle peer never replies.
	context.AfterFunc(ctx, func() { _ = ws.Close() })
	go c.writeLoop()
	go c.readLoop()
	return c
}

func (c *Conn) Context() context.Context { return c.ctx }
func (c *Conn) LocalAddr() net.Addr      { return c.ws.LocalAddr() }
func (c *Conn) RemoteAddr() net.Addr     { return c.ws.RemoteAddr() }
func (c *Conn) ALPN() string {
	if t, ok := c.ws.UnderlyingConn().(*tls.Conn); ok {
		return t.ConnectionState().NegotiatedProtocol
	}
	return ""
}

func (c *Conn) Close() {
	if c.ctx.Err() != nil {
		return
	}
	c.closeControl(websocket.CloseNormalClosure)
	c.cancel(net.ErrClosed)
}

func (c *Conn) closeControl(code int) {
	_ = c.ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(150*time.Millisecond))
}

func (c *Conn) readLoop() {
	if c.keepAlive > 0 {
		renew := func(string) error { return c.ws.SetReadDeadline(time.Now().Add(3 * c.keepAlive)) }
		c.ws.SetPongHandler(renew)
		if err := renew(""); err != nil {
			c.cancel(err)
			return
		}
	}
	for {
		kind, data, err := c.ws.ReadMessage()
		if err != nil {
			c.cancel(err)
			return
		}
		if kind != websocket.BinaryMessage {
			c.closeControl(websocket.CloseUnsupportedData)
			c.cancel(fmt.Errorf("%w: expected binary message", protocol.ErrInvalidWSSRecord))
			return
		}
		r, err := protocol.UnmarshalWSSRecord(data)
		if err == nil {
			err = c.dispatch(r)
		}
		if err != nil {
			c.closeControl(websocket.CloseProtocolError)
			c.cancel(err)
			return
		}
	}
}

func (c *Conn) writeLoop() {
	var pings <-chan time.Time
	if c.keepAlive > 0 {
		ticker := time.NewTicker(c.keepAlive)
		defer ticker.Stop()
		pings = ticker.C
	}
	for {
		var err error
		select {
		case <-c.ctx.Done():
			return
		case <-pings:
			err = c.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout))
		case msg := <-c.out:
			c.mu.Lock()
			c.space.wake()
			c.mu.Unlock()
			if c.ctx.Err() != nil {
				return
			}
			err = c.ws.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err == nil {
				err = c.ws.WriteMessage(websocket.BinaryMessage, msg)
			}
		}
		if errors.Is(err, websocket.ErrCloseSent) {
			// The reader may have just acknowledged a peer close. Let it
			// publish the actual close code (e.g. kicked or redirected).
			// A local Close also publishes its own cause after sending.
			return
		}
		if err != nil {
			c.cancel(err)
			return
		}
	}
}

// enqueueLocked is the serialization point for IDs, first writes and control
// records. Reliable cancellation must not silently disappear under pressure.
func (c *Conn) enqueueLocked(r protocol.WSSRecord) error {
	if err := context.Cause(c.ctx); err != nil {
		return err
	}
	wire, err := protocol.MarshalWSSRecord(r)
	if err != nil {
		return err
	}
	select {
	case c.out <- wire:
		return nil
	default:
		c.cancel(ErrQueueFull)
		return ErrQueueFull
	}
}

func (c *Conn) SendDatagram(data []byte) error {
	if len(data) > maxDatagramBytes {
		return ErrDatagramTooLarge
	}
	if _, _, err := protocol.ParseDatagram(data); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil {
		return context.Cause(c.ctx)
	}
	// Shed ephemeral traffic before reliable messages or control records.
	if len(c.out) >= maxDataRecords/2 {
		return ErrQueueFull
	}
	return c.enqueueLocked(protocol.WSSRecord{Type: protocol.WSSEphemeral, Payload: data})
}

func (c *Conn) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.ctx.Done():
		return nil, context.Cause(c.ctx)
	case b := <-c.datagrams:
		return b, nil
	}
}

func (c *Conn) Accept(ctx context.Context) (*Stream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.ctx.Done():
		// A notice may precede the close frame in the same socket read.
		select {
		case s := <-c.incoming:
			return s, nil
		default:
			return nil, context.Cause(c.ctx)
		}
	case s := <-c.incoming:
		return s, nil
	}
}

func (c *Conn) Open(ctx context.Context) (*Stream, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if err := context.Cause(c.ctx); err != nil {
			c.mu.Unlock()
			return nil, err
		}
		if c.nextClient >= protocol.WSSStreamLimit {
			c.mu.Unlock()
			return nil, errors.New("WSS stream IDs exhausted")
		}
		if c.localCount < maxStreams {
			s := c.newStreamLocked(c.nextClient)
			c.nextClient += 4
			c.localCount++
			c.mu.Unlock()
			return s, nil
		}
		ready := c.space.wait()
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.ctx.Done():
			return nil, context.Cause(c.ctx)
		case <-ready:
		}
	}
}

func (c *Conn) dispatch(r protocol.WSSRecord) error {
	if r.Type == protocol.WSSEphemeral {
		if len(r.Payload) > maxDatagramBytes {
			return nil
		}
		if _, _, err := protocol.ParseDatagram(r.Payload); err == nil {
			select {
			case c.datagrams <- r.Payload:
			default:
			}
		}
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	id := r.StreamID
	s := c.streams[id]
	if id&1 == 0 {
		if id > c.firstOpening || (id == c.firstOpening && (s == nil || !s.started)) {
			return fmt.Errorf("%w: reply on unopened stream %d", protocol.ErrInvalidWSSRecord, id)
		}
	} else if id >= c.nextServer {
		if id != c.nextServer || r.Type != protocol.WSSStream {
			return fmt.Errorf("%w: invalid push stream %d", protocol.ErrInvalidWSSRecord, id)
		}
		c.nextServer += 4
		if c.peerCount >= maxStreams || len(c.incoming) >= maxStreams {
			// Refuse this push without blocking replies to existing streams.
			if err := c.controlLocked(protocol.WSSStop, id, 1); err != nil {
				return err
			}
			return c.controlLocked(protocol.WSSReset, id, 1)
		}
		s = c.newStreamLocked(id)
		c.peerCount++
		c.incoming <- s
	}
	// Old IDs cannot start a new exchange. Ignore late bytes after cancellation.
	if s == nil {
		return nil
	}
	switch r.Type {
	case protocol.WSSStream:
		return s.receiveLocked(r)
	case protocol.WSSStop:
		if s.writeErr == nil {
			s.endWriteLocked(&StreamError{ID: id, Code: r.Code, Remote: true})
			return c.controlLocked(protocol.WSSReset, id, r.Code)
		}
	case protocol.WSSReset:
		if s.readErr == nil {
			s.endReadLocked(&StreamError{ID: id, Code: r.Code, Remote: true})
		}
	}
	return nil
}

func (c *Conn) controlLocked(kind protocol.WSSRecordType, id uint64, code uint32) error {
	return c.enqueueLocked(protocol.WSSRecord{Type: kind, StreamID: id, Code: code})
}
