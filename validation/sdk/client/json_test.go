package client

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestRequestJSON(t *testing.T) {
	type command struct {
		ID uint64 `json:"id"`
	}
	type receipt struct {
		Accepted uint64 `json:"accepted"`
	}
	const id = 1<<63 + 7

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn := dialBackend(t, ctx, func(_ context.Context, x *backend.Exchange) error {
		cmd, err := x.ReadJSON[command](64)
		if err != nil || cmd.ID != id || x.Open.Header.Group != 7 {
			return errors.New("wrong JSON command")
		}
		switch x.Open.Header.RouteKey {
		case 1:
			// The response is one document, even when split inside a number.
			reply, err := json.Marshal(receipt{Accepted: cmd.ID})
			if err != nil {
				return err
			}
			split := len(reply) - 2
			if err := x.Respond(reply[:split], false); err != nil {
				return err
			}
			return x.Respond(reply[split:], true)
		case 2:
			return x.RespondBytes([]byte(`{"accepted":"wrong type"}`))
		case 3:
			return x.RespondBytes([]byte(strings.Repeat(" ", 65)))
		default:
			return errors.New("internal handler error")
		}
	})
	c := New(conn, "loopback", "localhost", Options{MaxMessageBytes: 64})
	call := c.RequestJSON[receipt]
	_, err := call(ctx, 7, 2, command{id})
	if _, ok := errors.AsType[*json.UnmarshalTypeError](err); !ok {
		t.Fatalf("lost JSON error: %v", err)
	}
	if _, err := call(ctx, 7, 3, command{id}); !errors.Is(err, protocol.ErrMessageTooLarge) {
		t.Fatalf("expected response limit before decoding, got %v", err)
	}
	_, err = call(ctx, 7, 4, command{id})
	if gw, ok := errors.AsType[*GatewayError](err); !ok || gw.Reason != "backend handler failed" {
		t.Fatalf("lost gateway rejection: %v", err)
	}
	got, err := call(ctx, 7, 1, command{id})
	if err != nil || got.Accepted != id {
		t.Fatalf("typed response after failures: %+v, %v", got, err)
	}
}

func TestRequestJSONFailsBeforeOpeningStream(t *testing.T) {
	// A client without a transport would panic if a call tried to open a stream.
	c := new(Client)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.RequestJSON[int](ctx, 1, 2, make(chan int)); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation before marshal, got %v", err)
	}
	_, err := c.RequestJSON[int](t.Context(), 1, 2, make(chan int))
	if _, ok := errors.AsType[*json.UnsupportedTypeError](err); !ok {
		t.Fatalf("lost encode error: %v", err)
	}
	_, err = c.RequestJSON[int](t.Context(), 1, 2, strings.Repeat("a", protocol.MaxBodySize))
	if !errors.Is(err, protocol.ErrBodyTooLarge) {
		t.Fatalf("expected single-frame request limit, got %v", err)
	}
}

func TestPushDecodeJSON(t *testing.T) {
	type event struct{ ID, Count int }
	p := Push{Dest: protocol.DestPeer, Targets: []uint64{42}, Payload: []byte(`{"ID":5,"Count":"bad"}`)}
	got, err := p.DecodeJSON[event]()
	if err == nil || got != (event{}) {
		t.Fatalf("partial event escaped: %+v, %v", got, err)
	}
	p.Payload = []byte(`{"ID":5,"Count":2}`)
	if got, err := p.DecodeJSON[event](); err != nil || got != (event{5, 2}) || p.Targets[0] != 42 {
		t.Fatalf("decoded event: %+v, %v", got, err)
	}
}
