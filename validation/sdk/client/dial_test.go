package client

import (
	"context"
	"net"
	"testing"
	"time"
)

func TestDialSocketFamilyAndRelease(t *testing.T) {
	for network, address := range map[string]string{"udp4": "127.0.0.1:0", "udp6": "[::1]:0"} {
		t.Run(network, func(t *testing.T) {
			if network == "udp6" {
				probe, err := net.ListenPacket(network, address)
				if err != nil {
					t.Skipf("IPv6 loopback unavailable: %v", err)
				}
				probe.Close()
			}
			listener, dest, roots := startLoopbackQUICServerAt(t, address)
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			conn, err := DialConn(ctx, DialConfig{Address: dest, RootCAs: roots})
			if err != nil {
				t.Fatal(err)
			}
			defer conn.CloseWithError(0, "done")
			peer, err := listener.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			local := conn.LocalAddr().(*net.UDPAddr)
			if (local.IP.To4() != nil) != (network == "udp4") {
				t.Fatalf("unexpected %s local address: %s", network, local)
			}
			if err := peer.CloseWithError(0, "done"); err != nil {
				t.Fatal(err)
			}
			select {
			case <-conn.Context().Done():
			case <-ctx.Done():
				t.Fatal("remote close did not terminate connection")
			}
			for {
				socket, err := net.ListenUDP(network, local)
				if err == nil {
					socket.Close()
					return
				}
				select {
				case <-ctx.Done():
					t.Fatalf("socket was not released on remote close: %v", err)
				case <-time.After(time.Millisecond):
				}
			}
		})
	}
}
