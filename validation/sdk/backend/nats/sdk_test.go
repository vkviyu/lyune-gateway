//go:build natsintegration

package natsbackend_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Exercise the same public API against both broker authentication setups.
// The earlier raw-frame cases independently verify the on-wire contract.
func exerciseSDK(t *testing.T, c *client.Client, svc *service, token protocol.ConnToken) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	check(t, c.Heartbeat(ctx))
	s, err := c.OpenStream(ctx, 2, 0, []byte("early"), client.StreamOptions{})
	check(t, err)
	defer s.Close()
	part, err := s.Recv()
	check(t, err)
	if string(part) != "early response" {
		t.Fatalf("unexpected early reply %q", part)
	}
	if _, err = s.Recv(); err != io.EOF {
		t.Fatalf("missing reply EOF: %v", err)
	}
	check(t, s.End([]byte("late upload")))
	if got := await(t, svc.events); got != "late upload" {
		t.Fatalf("lost final DATA %q", got)
	}

	one, err := c.OpenStream(ctx, 2, 0, []byte("one"), client.StreamOptions{NoResponse: true})
	check(t, err)
	defer one.Close()
	check(t, one.End([]byte("way")))
	if _, err = one.Recv(); err != io.EOF {
		t.Fatalf("one-way receipt: %v", err)
	}
	if got := await(t, svc.events); got != "oneway" {
		t.Fatalf("one-way body: %q", got)
	}

	request(t, c, 0, "peer", "7:peer")
	peer := await(t, svc.peers)
	ids, err := peer.PushWithReport(ctx, []uint64{404}, []byte("unreachable"))
	check(t, err)
	if len(ids) != 1 || ids[0] != 404 {
		t.Fatalf("missing delivery report: %v", ids)
	}
	payload := bytes.Repeat([]byte("stream"), 24000)
	check(t, peer.PushFrom(ctx, []uint64{101}, bytes.NewReader(payload)))
	wire, err := c.Conn().AcceptStream(ctx)
	check(t, err)
	defer wire.Close()
	check(t, wire.SetReadDeadline(time.Now().Add(2*time.Second)))
	push, err := client.OpenPush(wire)
	check(t, err)
	var out bytes.Buffer
	n, err := push.WriteTo(&out)
	check(t, err)
	if push.Dest != protocol.DestPeer || len(push.Targets) != 1 || push.Targets[0] != 101 || n != int64(len(payload)) || !bytes.Equal(payload, out.Bytes()) {
		t.Fatalf("corrupt push: %d bytes, %v", n, push.Targets)
	}

	const group = 997
	members := []protocol.ConnToken{token}
	check(t, peer.JoinGroup(ctx, group, members))
	for {
		err = c.BindChannel(ctx, 3, group)
		if err == nil {
			break
		}
		var ge *client.GatewayError
		if !errors.As(err, &ge) || ge.Reason != "not a member of that group" || ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	check(t, peer.MulticastDatagram(ctx, []uint64{group}, []byte("state")))
	channel, data, err := c.ReceiveDatagram(ctx)
	check(t, err)
	if channel != 3 || string(data) != "state" {
		t.Fatalf("invalid channel datagram %d %q", channel, data)
	}
	check(t, c.UnbindChannel(ctx, 3))
	check(t, peer.LeaveGroup(ctx, group, members))
}

// Two simultaneous connections have the same dest ID. Only the selected
// connection token may be revoked. A second attempt reports that token.
func checkConnectionControl(t *testing.T, g *process, keep, extra *client.Client, svc *service) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	_, err := extra.Authenticate(ctx, []byte("7"))
	check(t, err)
	online := await(t, svc.online)
	request(t, extra, 0, "peer", "7:peer")
	peer := await(t, svc.peers)
	members := []protocol.ConnToken{online.ConnToken}
	const closed = ", reason: close\n"
	before := strings.Count(g.log(), closed)
	failed, err := peer.KickOffWithReport(ctx, members)
	check(t, err)
	if len(failed) != 0 {
		t.Fatal("live connection was reported as missing")
	}
	select {
	case <-extra.Closed():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	offline := await(t, svc.offline)
	if offline.ConnToken != online.ConnToken || offline.Sequence <= online.Sequence {
		t.Fatal("wrong connection retired")
	}
	check(t, keep.Heartbeat(ctx))
	// Offline revokes admission immediately. The QUIC slot is released only
	// after the gateway finishes draining the closing connection.
	g.wait(t, closed, before+1)
	failed, err = peer.KickOffWithReport(ctx, members)
	check(t, err)
	if len(failed) != 1 || failed[0] != online.ConnToken {
		t.Fatalf("unexpected stale token report: %x", failed)
	}
}
