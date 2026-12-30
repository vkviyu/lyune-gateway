//go:build integration

package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestServiceBackpressure(t *testing.T) {
	for _, direction := range []string{"request", "response"} {
		t.Run(direction, func(t *testing.T) {
			backend, addr, _, gateway := startHalfCloseGateway(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			conn := connectHalfCloseAgent(t, ctx, addr)
			upload := direction == "request"
			client, service := pressureExchange(t, ctx, conn, backend, !upload)
			sender, receiver := client, service
			if !upload {
				pressureReply(t, service, client, false)
				sender, receiver = service, client
			}

			// Distinct DATA bodies make a duplicated or skipped frame visible.
			const frames = 384
			var wire bytes.Buffer
			for i := range frames {
				body := bytes.Repeat([]byte{byte(i), byte(i >> 8)}, 8192)
				var flags protocol.Flags
				if i == frames-1 {
					flags = protocol.FlagEOF
				}
				frame, err := protocol.NewData(flags, body)
				halfCloseCheck(t, err)
				halfCloseCheck(t, protocol.WriteFrame(&wire, frame))
			}

			// Do not read the target stream yet. A short write alone could
			// just be a slow host. Require a full interval without progress.
			sent := 0
			for {
				halfCloseCheck(t, sender.SetWriteDeadline(time.Now().Add(200*time.Millisecond)))
				n, err := sender.Write(wire.Bytes()[sent:])
				sent += n
				if !os.IsTimeout(err) || sent == wire.Len() {
					t.Fatalf("expected bounded send before peer read, wrote %d/%d bytes: %v", sent, wire.Len(), err)
				}
				if n == 0 && sent > 0 {
					break
				}
				if ctx.Err() != nil {
					t.Fatal(ctx.Err())
				}
			}
			held := gateway.Snapshot(t)
			if held["paused_routes"] != "1" || held["flow_pauses"] == "" || held["flow_pauses"] == "0" {
				t.Fatalf("missing flow pause: %v", held)
			}
			t.Logf("sender paused after %d/%d DATA bytes", sent, wire.Len())

			// One useful exchange on the *same* two connections must finish
			// before the slow reader is allowed to release any stream credit.
			sibling, other := pressureExchange(t, ctx, conn, backend, true)
			pressureReply(t, other, sibling, true)

			deadline, _ := ctx.Deadline()
			halfCloseCheck(t, sender.SetWriteDeadline(deadline))
			done := make(chan error, 1)
			go func() {
				_, err := sender.Write(wire.Bytes()[sent:])
				if err == nil {
					err = sender.Close()
				}
				done <- err
			}()
			got, err := io.ReadAll(receiver)
			halfCloseCheck(t, err)
			halfCloseCheck(t, <-done)
			if !bytes.Equal(got, wire.Bytes()) {
				t.Fatalf("resumed stream changed, received %d/%d DATA bytes", len(got), wire.Len())
			}
			if upload {
				pressureReply(t, service, client, true)
			}
			doneMetrics := gateway.Snapshot(t)
			if doneMetrics["paused_routes"] != "0" || doneMetrics["inflight_routes"] != "0" || doneMetrics["rejected_streams"] != "0" {
				t.Fatalf("incomplete recovery: %v", doneMetrics)
			}
		})
	}
}

func pressureExchange(t *testing.T, ctx context.Context, client, backend *quic.Conn, final bool) (*quic.Stream, *quic.Stream) {
	t.Helper()
	deadline, _ := ctx.Deadline()
	sender, err := client.OpenStreamSync(ctx)
	halfCloseCheck(t, err)
	halfCloseCheck(t, sender.SetDeadline(deadline))
	open := pressureOpen(t, sender, protocol.ResponseRequired, final)
	receiver, err := backend.AcceptStream(ctx)
	halfCloseCheck(t, err)
	halfCloseCheck(t, receiver.SetDeadline(deadline))
	checkPressureOpen(t, receiver, open)
	return sender, receiver
}

func pressureReply(t *testing.T, backend, client *quic.Stream, final bool) {
	t.Helper()
	open := pressureOpen(t, backend, protocol.ResponseNone, final)
	checkPressureOpen(t, client, open)
}

func pressureOpen(t *testing.T, sender *quic.Stream, mode protocol.ResponseMode, final bool) *protocol.Frame {
	t.Helper()
	var flags protocol.Flags
	if final {
		flags = protocol.FlagEOF
	}
	open, err := protocol.NewOpen(protocol.DestService, 1, 0, mode, flags, []byte("service"))
	halfCloseCheck(t, err)
	halfCloseCheck(t, protocol.WriteFrame(sender, open))
	if final {
		halfCloseCheck(t, sender.Close())
	}
	return open
}

func checkPressureOpen(t *testing.T, receiver *quic.Stream, want *protocol.Frame) {
	t.Helper()
	got, err := protocol.ReadFrame(receiver)
	halfCloseCheck(t, err)
	if got.Header != want.Header || !bytes.Equal(got.Body, want.Body) {
		t.Fatalf("unexpected service OPEN: %v", got)
	}
	if want.Header.Flags.IsEOF() {
		if _, err := protocol.ReadFrame(receiver); err != io.EOF {
			t.Fatalf("missing service FIN: %v", err)
		}
	}
}
