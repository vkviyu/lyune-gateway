package client

import (
	"bytes"
	"context"
	"errors"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// BindChannel waits for the gateway to confirm membership in the given group.
func (c *Client) BindChannel(ctx context.Context, channel uint8, group uint64) error {
	body, err := protocol.BuildChannelBinding(channel, group)
	if err != nil {
		return err
	}
	return c.channelControl(ctx, protocol.ControlBindChannel, body)
}

// UnbindChannel removes the local channel mapping and verifies the receipt.
func (c *Client) UnbindChannel(ctx context.Context, channel uint8) error {
	if channel >= protocol.DatagramChannels {
		return protocol.ErrInvalidChannel
	}
	return c.channelControl(ctx, protocol.ControlUnbindChannel, []byte{channel})
}

func (c *Client) channelControl(ctx context.Context, code uint8, body []byte) error {
	reply, err := c.control(ctx, code, code, body)
	if err != nil {
		return err
	}
	if !bytes.Equal(body, reply.Body) {
		return errors.New("unexpected channel receipt")
	}
	return nil
}

// SendDatagram submits one unreliable, unfragmented message on a bound channel.
func (c *Client) SendDatagram(channel uint8, body []byte) error {
	data, err := protocol.AppendDatagram(nil, channel, body)
	if err != nil {
		return err
	}
	return c.conn.SendDatagram(data)
}

// ReceiveDatagram returns the next channel and payload. Do not run a competing
// raw datagram reader on the same connection.
func (c *Client) ReceiveDatagram(ctx context.Context) (uint8, []byte, error) {
	data, err := c.conn.ReceiveDatagram(ctx)
	if err != nil {
		return 0, nil, err
	}
	return protocol.ParseDatagram(data)
}
