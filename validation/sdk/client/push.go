package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/sequence"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Control is a gateway-initiated notice. Code is a protocol.Control*
// constant. A notice may race with transport closure, so also observe Closed.
type Control struct {
	Code uint8
	Body []byte
}

// Push is a complete .peer or .multicast message. Targets are destination IDs
// for peer pushes and group IDs for multicast pushes.
type Push struct {
	ReceivedAt time.Time
	Dest       protocol.DestKind
	Targets    []uint64
	Payload    []byte
}

// PushStream exposes one incoming push. Targets occur only in OPEN and are
// removed from the first application chunk.
type PushStream struct {
	Dest    protocol.DestKind
	Targets []uint64
	reader  io.Reader
	first   *protocol.Frame
	done    bool
	failure error
}

// OpenPush reads the routing prefix without waiting for the complete push.
func OpenPush(r io.Reader) (*PushStream, error) {
	f, err := sequence.ReadOpen(r)
	if err != nil {
		return nil, err
	}
	return parsePush(r, f)
}

func parsePush(r io.Reader, f *protocol.Frame) (*PushStream, error) {
	dest := f.Header.DestKind
	if (dest != protocol.DestPeer && dest != protocol.DestMulticast) || f.Header.Response != protocol.ResponseNone {
		return nil, errors.New("expected a peer or multicast push")
	}
	targets, payload, err := protocol.ParseTargetList(f.Body)
	if err != nil {
		return nil, fmt.Errorf("read push targets: %w", err)
	}
	f.Body = payload
	f.Header.BodyLen = uint16(len(payload))
	return &PushStream{Dest: dest, Targets: targets, reader: r, first: f}, nil
}

// Recv returns each chunk, then io.EOF. The caller may retain the bytes.
func (p *PushStream) Recv() ([]byte, error) {
	if p.failure != nil {
		return nil, p.failure
	}
	if p.done {
		return nil, io.EOF
	}
	f := p.first
	p.first = nil
	if f == nil {
		var err error
		f, err = sequence.ReadData(p.reader)
		if err != nil {
			p.failure = err
			return nil, err
		}
	}
	p.done = f.Header.Flags.IsEOF()
	return f.Body, nil
}

// WriteTo forwards remaining chunks without aggregating the push.
func (p *PushStream) WriteTo(dst io.Writer) (int64, error) { return sequence.Copy(dst, p.Recv) }

// ReadAll collects just the remaining payload, bounded by limit bytes.
func (p *PushStream) ReadAll(limit int) ([]byte, error) {
	if limit < 0 {
		return nil, errors.New("negative push limit")
	}
	return sequence.Collect(p.Recv, limit)
}

func (p *PushStream) collect(limit int) (Push, error) {
	body, err := p.ReadAll(limit)
	if err != nil {
		return Push{}, err
	}
	return Push{ReceivedAt: time.Now().UTC(), Dest: p.Dest, Targets: p.Targets, Payload: body}, nil
}

// ReadPeerPush collects a .peer push up to DefaultMessageLimit.
// Low-level callers own the reverse FIN and stream cancellation.
func ReadPeerPush(r io.Reader) (Push, error) {
	p, err := OpenPush(r)
	if err != nil {
		return Push{}, err
	}
	if p.Dest != protocol.DestPeer {
		return Push{}, errors.New("expected a peer push")
	}
	return p.collect(DefaultMessageLimit)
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
	complete, err := c.consumeIncoming(stream)
	if !complete {
		stream.CancelRead(1)
	}
	if err != nil && !errors.Is(err, io.EOF) && c.onError != nil {
		c.onError(fmt.Errorf("read incoming stream: %w", err))
	}
}

// A callback that stops consuming early releases only this push's read side.
func (c *Client) consumeIncoming(r io.Reader) (bool, error) {
	open, err := sequence.ReadOpen(r)
	if err != nil {
		return false, err
	}
	if h := open.Header; h.DestKind == protocol.DestGateway {
		if h.Response != protocol.ResponseNone || !h.Flags.IsEOF() || h.Group != 0 {
			return false, errors.New("invalid gateway notice")
		}
		if err := sequence.Finish(r); err != nil {
			return false, err
		}
		if c.onControl != nil {
			c.onControl(Control{Code: h.RouteKey, Body: open.Body})
		}
		return true, nil
	}
	p, err := parsePush(r, open)
	if err != nil {
		return false, err
	}
	var push Push
	switch {
	case c.onPushStream != nil:
		if err := c.onPushStream(p); err != nil {
			return false, err
		}
		if !p.done {
			return false, p.failure
		}
	case c.onPush != nil:
		push, err = p.collect(c.maxMessageBytes)
		if err != nil {
			return false, err
		}
	default:
		return false, nil
	}
	if err := sequence.Finish(r); err != nil {
		return false, err
	}
	if c.onPushStream == nil {
		c.onPush(push)
	}
	return true, nil
}
