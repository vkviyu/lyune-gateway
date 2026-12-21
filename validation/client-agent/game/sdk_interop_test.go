//go:build game && sdkinterop

package game

import (
	"bytes"
	"context"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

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
