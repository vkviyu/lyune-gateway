package backend

import (
	"context"
	"errors"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Peer represents a return path to the gateway that received the request.
// It can be retained for independent pushes while the path is live.
type Peer struct {
	address string
	write   func(context.Context, []*protocol.Frame) (*protocol.Frame, error)
}

// NewPeer is for transport adapters. write sends one push stream and returns
// its optional delivery report. It must support concurrent calls.
func NewPeer(address string, write func(context.Context, []*protocol.Frame) (*protocol.Frame, error)) *Peer {
	return &Peer{address: address, write: write}
}

// RemoteAddr returns the gateway endpoint or the NATS gateway session.
func (p *Peer) RemoteAddr() string { return p.address }

// SendFrames sends an OPEN and its DATA continuations. A push with FlagReport
// returns one DATA frame containing the gateway's delivery diagnostics.
// Supply a context deadline when waiting for a report.
func (p *Peer) SendFrames(ctx context.Context, frames ...*protocol.Frame) (*protocol.Frame, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(frames) == 0 || frames[0] == nil {
		return nil, errors.New("push requires OPEN")
	}
	h := frames[0].Header
	if h.Type != protocol.FrameOpen || h.Response != protocol.ResponseNone ||
		(h.DestKind != protocol.DestPeer && h.DestKind != protocol.DestMulticast && h.DestKind != protocol.DestGateway) {
		return nil, errors.New("invalid push OPEN")
	}
	for i, f := range frames {
		if f == nil || (i != 0 && f.Header.Type != protocol.FrameData) || f.Header.Flags.IsEOF() != (i == len(frames)-1) {
			return nil, errors.New("push requires OPEN, optional DATA and one final EOF")
		}
	}
	return p.write(ctx, frames)
}

// Push sends one no-response .peer OPEN. Success means the transport accepted
// the write. Both gateway processing and client delivery are asynchronous.
func (p *Peer) Push(ctx context.Context, targets []uint64, payload []byte) error {
	body, err := protocol.BuildTargetList(targets, payload)
	if err != nil {
		return err
	}
	return p.send(ctx, protocol.DestPeer, 0, body)
}

// JoinGroup grants room membership to the specified connections. Tokens come
// from ParseAuthContext on this gateway. As with Push, the write is asynchronous.
func (p *Peer) JoinGroup(ctx context.Context, group uint64, members []protocol.ConnToken) error {
	body, err := protocol.BuildGroupBinding(group, members)
	if err != nil {
		return err
	}
	return p.send(ctx, protocol.DestGateway, protocol.ControlJoinGroup, body)
}

func (p *Peer) send(ctx context.Context, dest protocol.DestKind, route uint8, body []byte) error {
	frame, err := protocol.NewOpen(dest, 0, route, protocol.ResponseNone, protocol.FlagEOF, body)
	if err != nil {
		return err
	}
	_, err = p.SendFrames(ctx, frame)
	return err
}
