//go:build game && sdkinterop

package game

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Exercise both Go bindings against the same group, including the low-level
// AcceptStream API on QUIC and automatic streaming callbacks on WSS.
func TestGoInterop(t *testing.T) {
	port, err := strconv.Atoi(os.Getenv("SDK_WSS_PORT"))
	check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("room-update"), 9000)
	received := make(chan error, 2)
	verify := func(p *client.PushStream) error {
		if p.Dest != protocol.DestMulticast {
			return fmt.Errorf("expected multicast, got %d", p.Dest)
		}
		var buf bytes.Buffer
		if _, err := p.WriteTo(&buf); err != nil {
			return err
		}
		if !bytes.Equal(buf.Bytes(), payload) {
			return errors.New("multicast payload changed")
		}
		return nil
	}
	cfg := roomConfig{players: 2, workers: 1, maintenanceMS: 10, wssPort: port}
	room := joinRoom(t, cfg, func(i int, dial *client.DialConfig) client.Options {
		if i == 0 {
			return client.Options{}
		}
		dial.Address = ""
		dial.WSS = &client.WSSConfig{URL: fmt.Sprintf("wss://127.0.0.1:%d", port), Origin: "http://localhost:5173"}
		return client.Options{
			OnPushStream: func(p *client.PushStream) error { received <- verify(p); return nil },
			OnError:      func(err error) { received <- err },
		}
	})
	cs, peer := room.clients, room.peer
	check(t, peer.MulticastDatagram(ctx, []uint64{roomID}, []byte("marker")))
	for i, c := range cs {
		ch, b, err := c.ReceiveDatagram(ctx)
		check(t, err)
		if ch != channel(i) || string(b) != "marker" {
			t.Fatalf("bad backend datagram on %s", c.Transport())
		}
	}
	verifyDatagrams(t, cs)
	check(t, peer.MulticastFrom(ctx, []uint64{roomID, 99999}, bytes.NewReader(payload)))
	s, err := cs[0].AcceptStream(ctx)
	check(t, err)
	deadline, _ := ctx.Deadline()
	check(t, s.SetDeadline(deadline))
	p, err := client.OpenPush(s)
	check(t, err)
	check(t, verify(p))
	check(t, s.Close())
	select {
	case err := <-received:
		check(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	check(t, peer.KickOff(ctx, room.members))
	for _, c := range cs {
		select {
		case <-c.Closed():
			if !errors.Is(c.CloseCause(), client.ErrKicked) {
				t.Fatalf("%s kick lost: %v", c.Transport(), c.CloseCause())
			}
		case <-ctx.Done():
			t.Fatalf("no %s kick: %v", c.Transport(), ctx.Err())
		}
	}
	t.Logf("Go QUIC ↔ WSS channel forwarding, backend datagrams, %d-byte streamed multicast and kick-off verified", len(payload))
}

// The Node process uses the packaged native API. The server uses only public
// Go SDK calls. Two service requests provide ordering barriers after auth and bind.
func TestNativeInterop(t *testing.T) {
	port, err := strconv.Atoi(os.Getenv("SDK_WSS_PORT"))
	check(t, err)
	l := startLobby(t, roomConfig{players: 2, workers: 1, maintenanceMS: 10, wssPort: port})
	_, rawPort, err := net.SplitHostPort(l.dial.Address)
	check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "../../client-sdk-room.mjs", rawPort)
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	check(t, cmd.Start())
	exited := make(chan struct{})
	var result error
	go func() { result = cmd.Wait(); close(exited) }()
	defer func() {
		cancel()
		<-exited
		if result != nil {
			t.Errorf("native clients: %v\n%s", result, log.String())
		} else {
			t.Log(log.String())
		}
	}()
	barrier := func(want string) {
		t.Helper()
		select {
		case got := <-l.echoes:
			if got != want {
				t.Fatalf("expected %q, received %q", want, got)
			}
		case <-exited:
			t.Fatal("clients exited before " + want)
		}
	}
	barrier("authenticated")
	var peer *backend.Peer
	members := make([]protocol.ConnToken, 2)
	for range members {
		select {
		case m := <-l.members:
			members[m.index], peer = m.token, m.server
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	check(t, peer.JoinGroup(ctx, roomID, members))
	barrier("bound")
	payload := bytes.Repeat([]byte("room-update"), 9000)
	check(t, peer.MulticastFrom(ctx, []uint64{roomID, 99999}, bytes.NewReader(payload)))
	<-exited
	if result == nil {
		l.expectOffline(t, members)
	}
}
