//go:build natsintegration

package natsbackend_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend/nats"
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func saturate(t *testing.T, c *client.Client, svc *service) {
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second)
	defer cancel()
	release := sync.OnceFunc(func() { close(svc.release) })
	defer release()
	const limit = 32
	done := make(chan error, limit)
	for range limit {
		go func() {
			data, err := c.Request(ctx, 2, 0, []byte("blocked"))
			if err == nil && string(data) != "done" {
				err = errors.New("unexpected blocked response")
			}
			done <- err
		}()
	}
	for range limit {
		select {
		case event := <-svc.events:
			if event != "blocked" {
				t.Fatalf("unexpected event: %s", event)
			}
		case err := <-done:
			t.Fatalf("premature failure: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	// These use the same physical client connection and different backends.
	_, err := c.Request(ctx, 2, 0, []byte("over-limit"))
	var ge *client.GatewayError
	if !errors.As(err, &ge) || ge.Reason != "backend unavailable" {
		t.Fatalf("limit was not enforced: %v", err)
	}
	request(t, c, 2, "still-live", "direct:still-live")
	release()
	for range limit {
		check(t, await(t, done))
	}
	request(t, c, 0, "recovered", "7:recovered")
}

func malformed(t *testing.T, c *client.Client, cfg natsbackend.Config) {
	nc, err := nats.Connect(cfg.URL, cfg.Options...)
	check(t, err)
	defer nc.Close()
	_, err = nc.Subscribe(prefix+".req.7.2.1", func(m *nats.Msg) {
		f, _ := protocol.UnmarshalFrame(m.Data)
		switch string(f.Body) {
		case "foreign":
			_ = nc.PublishRequest(m.Reply, "other.realm.in.s.x", nil)
		case "data-first":
			data, _ := protocol.NewData(protocol.FlagEOF, []byte("bad"))
			encoded, _ := protocol.MarshalFrame(data)
			_ = nc.Publish(m.Reply, encoded)
		case "misdirected":
			push, _ := protocol.NewOpen(protocol.DestPeer, 0, 0, protocol.ResponseNone, protocol.FlagEOF, []byte("bad"))
			encoded, _ := protocol.MarshalFrame(push)
			_ = nc.Publish(m.Reply, encoded)
		case "double":
			_ = nc.Publish(m.Reply, append(m.Data, m.Data...))
		}
	})
	check(t, err)
	check(t, nc.FlushTimeout(time.Second))
	for _, kind := range []string{"foreign", "data-first", "misdirected", "double"} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		_, err := c.Request(ctx, 2, 1, []byte(kind))
		cancel()
		var ge *client.GatewayError
		if !errors.As(err, &ge) || ge.Reason != "backend unavailable" {
			t.Fatalf("%s not rejected: %v", kind, err)
		}
		request(t, c, 0, "sibling", "7:sibling")
	}
}

// A saturated handler must not stall the shared queue dispatcher, even when
// its upload is still live. Route 2/1 has no other subscriber in this subtest.
func replicaBackpressure(t *testing.T, c *client.Client, cfg natsbackend.Config) {
	cfg.Routes = []natsbackend.Route{{Realm: 7, Group: 2, RouteKey: 1}}
	cfg.MaxInFlight, cfg.MaxBufferedFrames = 1, 1
	busy, canceled := make(chan struct{}, 1), make(chan error, 1)
	serve(t, cfg, func(ctx context.Context, x *backend.Exchange) error {
		if string(x.Open.Body) != "block" {
			return x.Respond(x.Open.Body, true)
		}
		busy <- struct{}{}
		<-ctx.Done()
		canceled <- context.Cause(ctx)
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	stream, err := c.Conn().OpenStreamSync(ctx)
	check(t, err)
	defer stream.CancelWrite(1)
	defer stream.CancelRead(1)
	check(t, stream.SetDeadline(time.Now().Add(4*time.Second)))
	open, err := protocol.NewOpen(protocol.DestService, 2, 1, protocol.ResponseRequired, 0, []byte("block"))
	check(t, err)
	check(t, protocol.WriteFrame(stream, open))
	await(t, busy)
	_, err = c.Request(ctx, 2, 1, []byte("over-limit"))
	var ge *client.GatewayError
	if !errors.As(err, &ge) || ge.Reason != "backend unavailable" {
		t.Fatalf("replica did not enforce MaxInFlight: %v", err)
	}
	request(t, c, 0, "parallel", "7:parallel")
	chunk, err := protocol.NewData(0, []byte("chunk"))
	check(t, err)
	check(t, protocol.WriteFrame(stream, chunk))
	check(t, protocol.WriteFrame(stream, chunk))
	if cause := await(t, canceled); cause == nil || !strings.Contains(cause.Error(), "over-limit DATA") {
		t.Fatalf("handler cancellation: %v", cause)
	}
	result, err := protocol.ReadFrame(stream)
	check(t, err)
	if result.Header.DestKind != protocol.DestGateway || result.Header.RouteKey != protocol.ControlGatewayError ||
		string(result.Body) != "backend unavailable" {
		t.Fatalf("unexpected overload response: %+v", result)
	}
	request(t, c, 1, "available", "available")
}

// This response is a valid frame, but the first response frame exceeds the
// local subscription budget. The gateway must fail the old generation
// without waiting for another message or closing the client session.
func TestReceiveOverflow(t *testing.T) {
	fixture := newRelayFixture(t, issueCredentials(t))
	fixture.maxPendingBytes = 256
	cfg := fixture.serviceConfig()
	cfg.Routes = []natsbackend.Route{{Realm: 7, Group: 1, RouteKey: 7}, {Realm: 7, Group: 2}}
	svc := &service{online: make(chan protocol.SessionLifecycle, 1), offline: make(chan protocol.SessionLifecycle, 1)}
	handle := svc.handler(0)
	serve(t, cfg, func(ctx context.Context, x *backend.Exchange) error {
		if string(x.Open.Body) == "large" {
			return x.Respond(make([]byte, 2048), true)
		}
		return handle(ctx, x)
	})
	g := fixture.startGateway(t)
	c := dial(t, fixture.gateway, "localhost")
	_, err := c.Authenticate(t.Context(), []byte("7"))
	check(t, err)
	await(t, svc.online)
	for generation := 1; generation <= 4; generation++ {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		_, err := c.Request(ctx, 2, 0, []byte("large"))
		cancel()
		var ge *client.GatewayError
		if !errors.As(err, &ge) || ge.Reason != "backend unavailable" {
			t.Fatalf("over-budget response in generation %d: %v", generation, err)
		}
		request(t, c, 2, "live", "direct:live")
		g.wait(t, "[NATS] broker ready", generation+1)
		request(t, c, 0, "healthy", "7:healthy")
	}
}
