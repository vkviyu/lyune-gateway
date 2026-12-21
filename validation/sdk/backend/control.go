package backend

import (
	"context"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// JoinGroup grants room membership to the specified connections. Tokens come
// from the gateway authentication context. Membership changes are asynchronous.
func (p *Peer) JoinGroup(ctx context.Context, group uint64, members []protocol.ConnToken) error {
	return p.membership(ctx, protocol.ControlJoinGroup, group, members)
}

// LeaveGroup removes the specified connections from a room.
func (p *Peer) LeaveGroup(ctx context.Context, group uint64, members []protocol.ConnToken) error {
	return p.membership(ctx, protocol.ControlLeaveGroup, group, members)
}

func (p *Peer) membership(ctx context.Context, code uint8, group uint64, tokens []protocol.ConnToken) error {
	body, err := protocol.BuildGroupBinding(group, tokens)
	if err != nil {
		return err
	}
	_, err = p.one(ctx, protocol.DestGateway, code, 0, body)
	return err
}

// KickOff closes specific connections using the opaque tokens issued by the gateway.
func (p *Peer) KickOff(ctx context.Context, tokens []protocol.ConnToken) error {
	_, err := p.kick(ctx, tokens, 0)
	return err
}

// KickOffWithReport returns connection tokens the gateway could not reach.
// A draining connection can remain addressable after its offline event.
func (p *Peer) KickOffWithReport(ctx context.Context, tokens []protocol.ConnToken) ([]protocol.ConnToken, error) {
	return p.kick(ctx, tokens, protocol.FlagReport)
}

func (p *Peer) kick(ctx context.Context, tokens []protocol.ConnToken, flags protocol.Flags) ([]protocol.ConnToken, error) {
	body, err := protocol.BuildTokenList(tokens)
	if err != nil {
		return nil, err
	}
	report, err := p.one(ctx, protocol.DestGateway, protocol.ControlKickOff, flags, body)
	if err != nil || flags == 0 {
		return nil, err
	}
	return protocol.ParseTokenList(report)
}
