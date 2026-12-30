//go:build natsintegration

package natsbackend_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func upload(ctx context.Context, c *client.Client, id string) error {
	stream, err := c.Conn().OpenStreamSync(ctx)
	if err != nil {
		return err
	}
	defer stream.CancelRead(1)
	defer stream.CancelWrite(1)
	_ = stream.SetDeadline(time.Now().Add(4 * time.Second))
	open, err := protocol.NewOpen(protocol.DestService, 2, 0, protocol.ResponseRequired, 0, []byte(id))
	if err != nil {
		return err
	}
	if err = protocol.WriteFrame(stream, open); err != nil {
		return err
	}
	expected := "7:" + id
	for j := range 8 {
		chunk := fmt.Sprintf("/%s-%d", id, j)
		expected += chunk
		var flags protocol.Flags
		if j == 7 {
			flags = protocol.FlagEOF
		}
		data, err := protocol.NewData(flags, []byte(chunk))
		if err != nil {
			return err
		}
		if err = protocol.WriteFrame(stream, data); err != nil {
			return err
		}
	}
	if err = stream.Close(); err != nil {
		return err
	}
	response, err := protocol.ReadFrame(stream)
	if err != nil {
		return err
	}
	if string(response.Body) != expected || !response.Header.Flags.IsEOF() {
		return fmt.Errorf("response mismatch %q", response.Body)
	}
	if _, err := protocol.ReadFrame(stream); err != io.EOF {
		return fmt.Errorf("missing response FIN: %v", err)
	}
	return nil
}

func halves(t *testing.T, c *client.Client, s *service) {
	t.Run("truncated request", func(t *testing.T) {
		for _, kind := range []string{"OPEN", "DATA"} {
			stream, err := c.Conn().OpenStreamSync(t.Context())
			check(t, err)
			check(t, stream.SetDeadline(time.Now().Add(3*time.Second)))
			var wire bytes.Buffer
			mode := protocol.ResponseRequired
			if kind == "DATA" {
				mode = protocol.ResponseNone
			}
			open, err := protocol.NewOpen(protocol.DestService, 2, 0, mode, 0, []byte("head"))
			check(t, err)
			check(t, protocol.WriteFrame(&wire, open))
			if kind == "DATA" {
				tail, err := protocol.NewData(protocol.FlagEOF, []byte("tail"))
				check(t, err)
				check(t, protocol.WriteFrame(&wire, tail))
			}
			_, err = stream.Write(wire.Bytes()[:wire.Len()-1])
			check(t, err)
			check(t, stream.Close())
			if _, err = protocol.ReadFrame(stream); !client.RemoteStreamError(err) {
				t.Fatalf("truncated %s should reset its response, got %v", kind, err)
			}
			request(t, c, 0, "still-live", "7:still-live")
		}
	})
	for _, scenario := range []string{"early", "stop", "one-way", "partial"} {
		t.Run(scenario, func(t *testing.T) {
			stream, err := c.Conn().OpenStreamSync(t.Context())
			check(t, err)
			defer stream.CancelWrite(1)
			defer stream.CancelRead(1)
			check(t, stream.SetDeadline(time.Now().Add(4*time.Second)))
			mode := protocol.ResponseRequired
			if scenario == "one-way" {
				mode = protocol.ResponseNone
			}
			open, err := protocol.NewOpen(protocol.DestService, 2, 0, mode, 0, []byte(scenario))
			check(t, err)
			check(t, protocol.WriteFrame(stream, open))
			if scenario != "one-way" {
				f, err := protocol.ReadFrame(stream)
				if scenario == "partial" {
					if err == nil {
						_, err = protocol.ReadFrame(stream)
					}
					if !client.RemoteStreamError(err) {
						t.Fatalf("expected reset, got %v", err)
					}
					return
				}
				check(t, err)
				if !f.Header.Flags.IsEOF() || (scenario == "early" && string(f.Body) != "early response") || (scenario == "stop" && string(f.Body) != "stopped") {
					t.Fatalf("bad response: %+v", f)
				}
				if _, err := protocol.ReadFrame(stream); err != io.EOF {
					t.Fatalf("missing FIN: %v", err)
				}
				if scenario == "stop" {
					select {
					case <-stream.Context().Done():
					case <-time.After(2 * time.Second):
						t.Fatal("missing STOP")
					}
					return
				}
			}
			data, err := protocol.NewData(protocol.FlagEOF, []byte("tail"))
			check(t, err)
			check(t, protocol.WriteFrame(stream, data))
			check(t, stream.Close())
			expected := "tail"
			if scenario == "one-way" {
				expected = "one-waytail"
				if _, err := protocol.ReadFrame(stream); err != io.EOF {
					t.Fatalf("missing empty FIN: %v", err)
				}
			}
			if event := await(t, s.events); event != expected {
				t.Fatalf("upload: %q", event)
			}
		})
	}
}

func push(t *testing.T, c, d *client.Client, s *service) {
	request(t, c, 0, "peer", "7:peer")
	peer := await(t, s.peers)
	// Send after the originating request has already been retired.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	body, err := protocol.BuildTargetList([]uint64{101, 404}, []byte("hello"))
	check(t, err)
	head, err := protocol.NewOpen(protocol.DestPeer, 0, 0, protocol.ResponseNone, protocol.FlagReport, body)
	check(t, err)
	tail, err := protocol.NewData(protocol.FlagEOF, []byte(" world"))
	check(t, err)
	report, err := peer.SendFrames(ctx, head, tail)
	check(t, err)
	ids, _, err := protocol.ParseTargetList(report.Body)
	check(t, err)
	if len(ids) != 1 || ids[0] != 404 {
		t.Fatalf("unexpected report %v", ids)
	}
	stream, err := c.Conn().AcceptStream(ctx)
	check(t, err)
	defer stream.Close()
	check(t, stream.SetReadDeadline(time.Now().Add(2*time.Second)))
	f, err := protocol.ReadFrame(stream)
	check(t, err)
	_, text, err := protocol.ParseTargetList(f.Body)
	check(t, err)
	next, err := protocol.ReadFrame(stream)
	check(t, err)
	if string(text) != "hello" || string(next.Body) != " world" || !next.Header.Flags.IsEOF() {
		t.Fatal("bad downstream stream")
	}
	timeout, stop := context.WithTimeout(ctx, 120*time.Millisecond)
	defer stop()
	if _, err := d.Conn().AcceptStream(timeout); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("push crossed realms: %v", err)
	}
}

func multicast(t *testing.T, c *client.Client, svc *service, token protocol.ConnToken) {
	request(t, c, 0, "peer", "7:peer")
	peer := await(t, svc.peers)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	const room = 1357
	check(t, peer.JoinGroup(ctx, room, []protocol.ConnToken{token}))
	body, err := protocol.BuildTargetList([]uint64{room, 9999}, []byte("room update"))
	check(t, err)
	open, err := protocol.NewOpen(protocol.DestMulticast, 0, 0, protocol.ResponseNone, protocol.FlagEOF|protocol.FlagReport, body)
	check(t, err)
	report, err := peer.SendFrames(ctx, open)
	check(t, err)
	missing, _, err := protocol.ParseTargetList(report.Body)
	check(t, err)
	if len(missing) != 1 || missing[0] != 9999 {
		t.Fatalf("unexpected multicast report %v", missing)
	}
	stream, err := c.Conn().AcceptStream(ctx)
	check(t, err)
	defer stream.Close()
	check(t, stream.SetReadDeadline(time.Now().Add(2*time.Second)))
	frame, err := protocol.ReadFrame(stream)
	check(t, err)
	_, payload, err := protocol.ParseTargetList(frame.Body)
	check(t, err)
	if frame.Header.DestKind != protocol.DestMulticast || string(payload) != "room update" || !frame.Header.Flags.IsEOF() {
		t.Fatalf("unexpected multicast frame: %+v", frame)
	}
}
