package backend

import (
	"context"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Peer is the Gateway connection on which the request arrived.
type Peer struct{ conn *quic.Conn }

// RemoteAddr returns the address of the connected gateway.
func (p *Peer) RemoteAddr() string { return p.conn.RemoteAddr().String() }

// Push sends one no-response .peer OPEN. Success means it was written to the
// Gateway connection. Individual client delivery is asynchronous.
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
	stream, err := p.conn.OpenStreamSync(ctx)
	if err != nil {
		return err
	}
	defer stream.CancelRead(0)
	cancelWrite := context.AfterFunc(ctx, func() { stream.CancelWrite(1) })
	defer cancelWrite()
	if err := protocol.WriteFrame(stream, frame); err != nil {
		stream.CancelWrite(1)
		return err
	}
	if !cancelWrite() {
		return ctx.Err()
	}
	return stream.Close()
}
