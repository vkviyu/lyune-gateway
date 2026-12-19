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
		stream.CancelRead(1)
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
	frame, err := sequence.ReadOpen(r)
	if err != nil {
		return Push{}, err
	}
	if frame.Header.DestKind != protocol.DestPeer || !frame.Header.Flags.IsEOF() {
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
