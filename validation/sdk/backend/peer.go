package backend

import (
	"context"
	"errors"
	"io"

	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/sequence"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// MaxStreamTargets matches the gateway's per-stream fan-out limit. A single
// OPEN carrying EOF is limited only by the frame size.
const MaxStreamTargets = 8

var ErrTooManyStreamTargets = errors.New("streaming push exceeds the gateway target limit")

// FrameProducer writes one OPEN and its DATA continuations. The adapter must
// consume each frame synchronously. On failure it must abort the incomplete push.
type FrameProducer func(send func(*protocol.Frame) error) error

// Peer is a concurrent return path to the gateway that received the request.
// Retain it for independent pushes only while that path is live.
type Peer struct {
	address string
	batch   func(context.Context, []*protocol.Frame) (*protocol.Frame, error)
	stream  func(context.Context, bool, FrameProducer) (*protocol.Frame, error)
}

// NewPeer adapts a batch-only transport. Use NewStreamingPeer to also support
// PushFrom and MulticastFrom without retaining a complete message.
func NewPeer(address string, write func(context.Context, []*protocol.Frame) (*protocol.Frame, error)) *Peer {
	return &Peer{address: address, batch: write}
}

// NewStreamingPeer is for transport adapters. The boolean requests a delivery
// report, which the adapter registers before publishing the first frame.
func NewStreamingPeer(address string, write func(context.Context, bool, FrameProducer) (*protocol.Frame, error)) *Peer {
	return &Peer{address: address, stream: write}
}

// RemoteAddr returns the gateway endpoint or NATS gateway session.
func (p *Peer) RemoteAddr() string { return p.address }

// SendFrames validates an entire OPEN/DATA sequence before handing it to the
// transport. FlagReport requests one DATA reply with delivery diagnostics.
func (p *Peer) SendFrames(ctx context.Context, frames ...*protocol.Frame) (*protocol.Frame, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validatePush(frames); err != nil {
		return nil, err
	}
	if p.batch != nil {
		return p.batch(ctx, frames)
	}
	return p.stream(ctx, frames[0].Header.Flags&protocol.FlagReport != 0, func(send func(*protocol.Frame) error) error {
		for _, f := range frames {
			if err := send(f); err != nil {
				return err
			}
		}
		return nil
	})
}

func validatePush(frames []*protocol.Frame) error {
	if len(frames) == 0 || frames[0] == nil {
		return errors.New("push requires OPEN")
	}
	h := frames[0].Header
	if h.Type != protocol.FrameOpen || h.Response != protocol.ResponseNone ||
		(h.DestKind != protocol.DestPeer && h.DestKind != protocol.DestMulticast && h.DestKind != protocol.DestGateway) {
		return errors.New("invalid push OPEN")
	}
	for i, f := range frames {
		if f == nil || (i > 0 && f.Header.Type != protocol.FrameData) || f.Header.Flags.IsEOF() != (i == len(frames)-1) {
			return errors.New("push requires OPEN, optional DATA and one final EOF")
		}
		if err := f.Validate(); err != nil {
			return err
		}
	}
	if h.DestKind == protocol.DestGateway {
		if len(frames) != 1 || (h.RouteKey != protocol.ControlKickOff && h.RouteKey != protocol.ControlJoinGroup && h.RouteKey != protocol.ControlLeaveGroup) {
			return errors.New("expected a single backend control")
		}
		if h.Flags&protocol.FlagReport != 0 && h.RouteKey != protocol.ControlKickOff {
			return errors.New("group membership changes do not support reports")
		}
	} else if len(frames) > 1 {
		targets, _, err := protocol.ParseTargetList(frames[0].Body)
		if err != nil {
			return err
		}
		if len(targets) > MaxStreamTargets {
			return ErrTooManyStreamTargets
		}
	}
	if h.Flags&protocol.FlagUnreliable != 0 && (h.DestKind != protocol.DestMulticast || len(frames) != 1) {
		return errors.New("unreliable delivery requires a single multicast frame")
	}
	return nil
}

// Push writes one .peer message. Success means the transport accepted the
// message locally. Use PushWithReport for gateway delivery diagnostics.
func (p *Peer) Push(ctx context.Context, targets []uint64, payload []byte) error {
	_, err := p.deliver(ctx, protocol.DestPeer, targets, payload, 0)
	return err
}

// Multicast addresses groups whose membership is maintained by the gateway.
func (p *Peer) Multicast(ctx context.Context, groups []uint64, payload []byte) error {
	_, err := p.deliver(ctx, protocol.DestMulticast, groups, payload, 0)
	return err
}

// MulticastDatagram sends one transient update to members with bound channels.
func (p *Peer) MulticastDatagram(ctx context.Context, groups []uint64, payload []byte) error {
	_, err := p.deliver(ctx, protocol.DestMulticast, groups, payload, protocol.FlagUnreliable)
	return err
}

// PushWithReport returns the destination IDs that the receiving gateway
// reports as undeliverable. It does not acknowledge application processing.
func (p *Peer) PushWithReport(ctx context.Context, targets []uint64, payload []byte) ([]uint64, error) {
	return p.deliver(ctx, protocol.DestPeer, targets, payload, protocol.FlagReport)
}

// MulticastWithReport returns the groups reported as unreachable locally.
func (p *Peer) MulticastWithReport(ctx context.Context, groups []uint64, payload []byte) ([]uint64, error) {
	return p.deliver(ctx, protocol.DestMulticast, groups, payload, protocol.FlagReport)
}

func (p *Peer) deliver(ctx context.Context, dest protocol.DestKind, targets []uint64, payload []byte, flags protocol.Flags) ([]uint64, error) {
	body, err := protocol.BuildTargetList(targets, payload)
	if err != nil {
		return nil, err
	}
	report, err := p.one(ctx, dest, 0, flags, body)
	if err != nil || flags&protocol.FlagReport == 0 {
		return nil, err
	}
	ids, tail, err := protocol.ParseTargetList(report)
	if err != nil {
		return nil, err
	}
	if len(tail) != 0 {
		return nil, errors.New("trailing bytes in delivery report")
	}
	return ids, nil
}

func (p *Peer) one(ctx context.Context, dest protocol.DestKind, route uint8, flags protocol.Flags, body []byte) ([]byte, error) {
	f, err := protocol.NewOpen(dest, 0, route, protocol.ResponseNone, flags|protocol.FlagEOF, body)
	if err != nil {
		return nil, err
	}
	reply, err := p.SendFrames(ctx, f)
	if err != nil || flags&protocol.FlagReport == 0 {
		return nil, err
	}
	if reply == nil || reply.Header.Type != protocol.FrameData || !reply.Header.Flags.IsEOF() {
		return nil, errors.New("invalid delivery report")
	}
	return reply.Body, nil
}

// PushFrom streams a reader to a list of destinations. OPEN carries the target
// list. The caller owns src and is responsible for interrupting blocked reads.
func (p *Peer) PushFrom(ctx context.Context, targets []uint64, src io.Reader) error {
	return p.sendFrom(ctx, protocol.DestPeer, targets, src)
}

// MulticastFrom streams a reader to the selected groups.
func (p *Peer) MulticastFrom(ctx context.Context, groups []uint64, src io.Reader) error {
	return p.sendFrom(ctx, protocol.DestMulticast, groups, src)
}

func (p *Peer) sendFrom(ctx context.Context, dest protocol.DestKind, targets []uint64, src io.Reader) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(targets) > MaxStreamTargets {
		return ErrTooManyStreamTargets
	}
	if p.stream == nil {
		return errors.New("peer transport does not support incremental pushes")
	}
	prefix, err := protocol.BuildTargetList(targets, nil)
	if err != nil {
		return err
	}
	first, err := protocol.NewOpen(dest, 0, 0, protocol.ResponseNone, 0, prefix)
	if err != nil {
		return err
	}
	_, err = p.stream(ctx, false, func(send func(*protocol.Frame) error) error {
		if err := send(first); err != nil {
			return err
		}
		return sequence.SendFrom(src, func(chunk []byte, final bool) error {
			var flags protocol.Flags
			if final {
				flags = protocol.FlagEOF
			}
			f, err := protocol.NewData(flags, chunk)
			if err != nil {
				return err
			}
			return send(f)
		})
	})
	return err
}
