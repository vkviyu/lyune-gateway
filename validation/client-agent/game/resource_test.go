//go:build game && resources

package game

import (
	"bytes"
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

var memoryRounds = flag.Int("memory-rounds", 8, "number of rounds holding 1024 partial maximum-size OPEN frames")

// The normal backend closes the response immediately after EOF. Hold the QUIC
// FIN separately here so the gateway must retain every complete auth response.
type resourceBackend struct {
	sent     chan struct{}
	finish   chan struct{}
	opaque   []byte
	payload  []byte
	received atomic.Int64
}

func (b *resourceBackend) serve(ctx context.Context, conn *quic.Conn) {
	var streams sync.WaitGroup
	defer streams.Wait()
	for {
		s, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}
		streams.Go(func() {
			defer s.Close()
			if err := b.handle(ctx, s); err != nil {
				s.CancelWrite(1)
				s.CancelRead(1)
			}
		})
	}
}

func (b *resourceBackend) handle(ctx context.Context, s *quic.Stream) error {
	frame, err := protocol.ReadFrame(s)
	if err != nil {
		return err
	}
	if _, err := protocol.ReadFrame(s); err != io.EOF {
		return fmt.Errorf("request must end with FIN")
	}
	h := frame.Header
	if h.DestKind == protocol.DestService {
		if !bytes.Equal(frame.Body, b.payload) {
			return fmt.Errorf("unexpected service payload")
		}
		b.received.Add(1)
		reply, err := protocol.NewOpen(h.DestKind, h.Group, h.RouteKey, protocol.ResponseNone, protocol.FlagEOF, []byte("ok"))
		if err != nil {
			return err
		}
		return protocol.WriteFrame(s, reply)
	}
	if h.RouteKey != protocol.ControlAuthRequest {
		return nil // lifecycle events
	}
	_, _, body, err := protocol.ParseAuthContext(frame.Body)
	if err != nil || len(body) != 2 {
		return fmt.Errorf("unexpected auth context")
	}
	grant, err := protocol.BuildAuthGrant(uint64(binary.BigEndian.Uint16(body))+1, 900, b.opaque)
	if err != nil {
		return err
	}
	reply, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlAuthSuccess, protocol.ResponseNone, protocol.FlagEOF, grant)
	if err != nil {
		return err
	}
	if err := protocol.WriteFrame(s, reply); err != nil {
		return err
	}
	select {
	case b.sent <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-b.finish:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func sampleRSS(t *testing.T, room *lobby, stage string, auth, partial int) {
	t.Helper()
	// Let queued writes and ACKs settle. Sample only the gateway, never
	// the Go process which hosts both the generator and backend.
	time.Sleep(250 * time.Millisecond)
	// A periodic lease renewal is counted as a route until its backend FIN.
	// Only this gauge may take another sample. Never retry a rejected stream,
	// missing authentication, or incorrect number of partial frames.
	deadline := time.Now().Add(time.Second)
	for {
		snapshot := room.gateway.Snapshot(t)
		if snapshot["inflight_auth"] != strconv.Itoa(auth) || snapshot["frame_spills"] != strconv.Itoa(partial) ||
			snapshot["rejected_streams"] != "0" || snapshot["terminal_overflows"] != "0" {
			t.Fatalf("%s: unexpected gateway state %v", stage, snapshot)
		}
		if snapshot["inflight_routes"] == "0" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: pending routes did not drain %v", stage, snapshot)
		}
		time.Sleep(10 * time.Millisecond)
	}
	out, err := exec.Command("ps", "-p", strconv.Itoa(room.gateway.Process.Pid), "-o", "rss=").Output()
	check(t, err)
	kb, err := strconv.Atoi(strings.TrimSpace(string(out)))
	check(t, err)
	if kb <= 0 {
		t.Fatalf("invalid RSS %d", kb)
	}
	t.Logf("%s gateway_rss_kib=%d auth=%d partial=%d", stage, kb, auth, partial)
}

func TestMaxFrameMemory(t *testing.T) {
	const sessions, perSession = 64, 16
	if *memoryRounds < 1 {
		t.Fatal("memory-rounds must be positive")
	}
	b := resourceBackend{
		sent: make(chan struct{}, sessions), finish: make(chan struct{}),
		opaque:  bytes.Repeat([]byte{0x5a}, protocol.MaxBodySize-protocol.AuthGrantSize),
		payload: bytes.Repeat([]byte{0xa5}, protocol.MaxBodySize),
	}
	room := startLobby(t, roomConfig{players: sessions, workers: 1, maintenanceMS: 10, serveConn: b.serve})
	sampleRSS(t, room, "ready", 0, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	var clients [sessions]*client.Client
	for i := range clients {
		c, err := client.Dial(ctx, room.dial, client.Options{})
		check(t, err)
		defer c.Close("memory test complete")
		clients[i] = c
	}
	sampleRSS(t, room, "connected", 0, 0)
	results := make(chan error, sessions)
	for i, c := range clients {
		go func() {
			grant, err := c.Authenticate(ctx, binary.BigEndian.AppendUint16(nil, uint16(i)))
			if err == nil && (grant.DestID != uint64(i+1) || !bytes.Equal(grant.Opaque, b.opaque)) {
				err = fmt.Errorf("invalid auth grant for client %d", i)
			}
			results <- err
		}()
	}
	for i := range sessions {
		select {
		case <-b.sent:
		case err := <-results:
			t.Fatalf("auth completed before FIN after %d replies: %v", i, err)
		case <-ctx.Done():
			t.Fatalf("auth responses %d/%d: %v", i, sessions, ctx.Err())
		}
	}
	sampleRSS(t, room, "auth_waiting_for_fin", sessions, 0)
	if len(results) != 0 {
		t.Fatal("auth completed before FIN")
	}
	close(b.finish)
	for range clients {
		check(t, <-results)
	}
	sampleRSS(t, room, "admitted", 0, 0)

	request, err := protocol.NewOpen(protocol.DestService, 1, 0, protocol.ResponseRequired, protocol.FlagEOF, b.payload)
	check(t, err)
	wire, err := protocol.MarshalFrame(request)
	check(t, err)
	deadline, _ := ctx.Deadline()
	for pass := 1; pass <= *memoryRounds; pass++ {
		var streams [sessions * perSession]client.BidiStream
		for i := range streams {
			s, err := clients[i%sessions].OpenBidiStream(ctx)
			check(t, err)
			check(t, s.SetDeadline(deadline))
			_, err = s.Write(wire[:len(wire)-1])
			check(t, err)
			streams[i] = s
		}
		sampleRSS(t, room, fmt.Sprintf("partial_%d", pass), 0, len(streams))
		if b.received.Load() != int64((pass-1)*len(streams)) {
			t.Fatal("incomplete frame reached backend")
		}
		for _, s := range streams {
			_, err := s.Write(wire[len(wire)-1:])
			check(t, err)
			check(t, s.Close())
			frame, err := protocol.ReadFrame(s)
			check(t, err)
			if string(frame.Body) != "ok" || frame.Header.DestKind != protocol.DestService || !frame.Header.Flags.IsEOF() {
				t.Fatalf("unexpected service response: %v", frame)
			}
			if _, err := protocol.ReadFrame(s); err != io.EOF {
				t.Fatalf("missing response FIN: %v", err)
			}
		}
		if b.received.Load() != int64(pass*len(streams)) {
			t.Fatal("service request count mismatch")
		}
		sampleRSS(t, room, fmt.Sprintf("complete_%d", pass), 0, 0)
	}
}
