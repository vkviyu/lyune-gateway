//go:build natsintegration

package natsbackend_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend/nats"
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

type service struct {
	calls           [2]atomic.Int32
	changes         atomic.Int32
	events          chan string
	release         chan struct{}
	peers           chan *backend.Peer
	online, offline chan protocol.SessionLifecycle
}

func (s *service) handler(replica int) backend.Handler {
	return func(ctx context.Context, x *backend.Exchange) error {
		r, ok := natsbackend.RouteFromContext(ctx)
		if !ok {
			return errors.New("missing route context")
		}
		if x.Open.Header.DestKind == protocol.DestGateway {
			switch x.Open.Header.RouteKey {
			case protocol.ControlSessionOnline, protocol.ControlSessionOffline:
				event, err := protocol.ParseSessionLifecycle(x.Open.Body)
				if err != nil || event.Realm != r.Realm || r.RouteKey != uint8(r.Realm) {
					return errors.New("wrong lifecycle route")
				}
				if x.Open.Header.RouteKey == protocol.ControlSessionOnline {
					s.online <- event
				} else {
					s.offline <- event
				}
				return nil
			}
			realm, _, credentials, err := protocol.ParseAuthContext(x.Open.Body)
			if err != nil || realm != r.Realm || r.RouteKey != uint8(realm) {
				return errors.New("wrong auth route")
			}
			code, body := protocol.ControlAuthFailure, []byte("denied")
			if string(credentials) == fmt.Sprint(realm) {
				// Same user ID on two realms to detect a cross-tenant delivery.
				code = protocol.ControlAuthSuccess
				body, err = protocol.BuildAuthGrant(101, 300, []byte(fmt.Sprint(realm)))
				if err != nil {
					return err
				}
			}
			f, err := protocol.NewOpen(protocol.DestGateway, 0, code, protocol.ResponseNone, protocol.FlagEOF, body)
			if err != nil {
				return err
			}
			return x.WriteFrame(f)
		}
		s.calls[replica].Add(1)
		if len(x.Open.Body) == protocol.MaxBodySize {
			return x.Respond(x.Open.Body, true)
		}
		switch string(x.Open.Body) {
		case "blocked":
			s.events <- "blocked"
			select {
			case <-s.release:
				return x.Respond([]byte("done"), true)
			case <-ctx.Done():
				return ctx.Err()
			}
		case "raw-fin":
			_, err := x.ReadData()
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				return fmt.Errorf("expected transport truncation, got %v", err)
			}
			return x.Respond([]byte("truncated"), true)
		case "peer":
			s.peers <- x.Peer
		case "hold", "cancel":
			if string(x.Open.Body) == "hold" {
				s.changes.Add(1)
			}
			s.events <- string(x.Open.Body)
			<-ctx.Done()
			s.events <- "canceled"
			return nil
		case "early":
			if err := x.Respond([]byte("early response"), true); err != nil {
				return err
			}
			tail, err := x.ReadData()
			if err == nil {
				s.events <- string(tail.Body)
			}
			return err
		case "stop":
			x.StopReading()
			return x.Respond([]byte("stopped"), true)
		case "partial":
			if err := x.Respond([]byte("head"), false); err != nil {
				return err
			}
			return errors.New("interrupted response")
		}
		body := bytes.Clone(x.Open.Body)
		for f := x.Open; !f.Header.Flags.IsEOF(); {
			var err error
			f, err = x.ReadData()
			if err != nil {
				return err
			}
			body = append(body, f.Body...)
		}
		if x.Open.Header.Response == protocol.ResponseNone {
			s.events <- string(body)
			return nil
		}
		return x.Respond(fmt.Appendf(nil, "%d:%s", r.Realm, body), true)
	}
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for event")
		panic("unreachable")
	}
}

func request(t *testing.T, c *client.Client, key uint8, body, expected string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	got, err := c.Request(ctx, 2, key, []byte(body))
	if err != nil || string(got) != expected {
		t.Fatalf("request 2/%d: got %q (%v), want %q", key, got, err, expected)
	}
}

func TestRelay(t *testing.T) { runRelay(t, credentials{}) }

func TestRelayCredentials(t *testing.T) { runRelay(t, issueCredentials(t)) }

func runRelay(t *testing.T, auth credentials) {
	t.Helper()
	fixture := newRelayFixture(t, auth)
	cfg := fixture.serviceConfig()
	if auth.config != "" {
		t.Run("Permissions", func(t *testing.T) { auth.checkPermissions(t, cfg.URL) })
	}
	svc := &service{
		release: make(chan struct{}), events: make(chan string, 64), peers: make(chan *backend.Peer, 4),
		online: make(chan protocol.SessionLifecycle, 16), offline: make(chan protocol.SessionLifecycle, 16),
	}
	for _, realm := range []uint16{7, 8} {
		cfg.Routes = append(cfg.Routes, natsbackend.Route{Realm: realm, Group: 1, RouteKey: uint8(realm)}, natsbackend.Route{Realm: realm, Group: 2}, natsbackend.Route{Realm: realm, Group: 2, RouteKey: 3})
	}
	a, b := serve(t, cfg, svc.handler(0)), serve(t, cfg, svc.handler(1))
	g := fixture.startGateway(t)
	c, d := dial(t, fixture.gateway, "localhost"), dial(t, fixture.gateway, "b.test")
	sessions := make(map[uint16]protocol.SessionLifecycle)
	for conn, realm := range map[*client.Client]string{c: "7", d: "8"} {
		grant, err := conn.Authenticate(t.Context(), []byte(realm))
		check(t, err)
		if grant.DestID != 101 || string(grant.Opaque) != realm {
			t.Fatalf("wrong grant for %s: %+v", realm, grant)
		}
		event := await(t, svc.online)
		if fmt.Sprint(event.Realm) != realm || event.DestID != grant.DestID || event.Sequence != 1 {
			t.Fatalf("wrong online event: %+v", event)
		}
		sessions[event.Realm] = event
		request(t, conn, 0, "hello", realm+":hello")
	}
	request(t, c, 2, "hello", "direct:hello")
	t.Run("Denied", func(t *testing.T) {
		bad := dial(t, fixture.gateway, "b.test")
		_, err := bad.Authenticate(t.Context(), []byte("7"))
		var denied *client.AuthError
		if !errors.As(err, &denied) || denied.Reason != "denied" {
			t.Fatalf("cross-realm credential: %v", err)
		}
	})
	t.Run("NoResponders", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		_, err := c.Request(ctx, 2, 1, []byte("missing"))
		var ge *client.GatewayError
		if !errors.As(err, &ge) || ge.Reason != "backend unavailable" {
			t.Fatalf("no responders: %v", err)
		}
		request(t, c, 0, "live", "7:live")
	})
	t.Run("QueueAffinity", func(t *testing.T) {
		parallel(t, 24, func(i int) error { return upload(t.Context(), c, fmt.Sprintf("%02d", i)) })
		if svc.calls[0].Load() == 0 || svc.calls[1].Load() == 0 {
			t.Fatal("both replicas should receive requests")
		}
		t.Logf("replica calls %d / %d", svc.calls[0].Load(), svc.calls[1].Load())
	})
	t.Run("LargestFrame", func(t *testing.T) {
		payload := strings.Repeat("x", protocol.MaxBodySize)
		request(t, c, 0, payload, payload)
	})
	t.Run("RejectedPushes", func(t *testing.T) { rejectedPushes(t, c, cfg) })
	t.Run("Limits", func(t *testing.T) { saturate(t, c, svc) })
	t.Run("Malformed", func(t *testing.T) { malformed(t, c, cfg) })
	t.Run("ReplicaBackpressure", func(t *testing.T) { replicaBackpressure(t, c, cfg) })
	t.Run("TransportFIN", func(t *testing.T) {
		stream, err := c.Conn().OpenStreamSync(t.Context())
		check(t, err)
		check(t, stream.SetDeadline(time.Now().Add(3*time.Second)))
		open, err := protocol.NewOpen(protocol.DestService, 2, 0, protocol.ResponseRequired, 0, []byte("raw-fin"))
		check(t, err)
		check(t, protocol.WriteFrame(stream, open))
		check(t, stream.Close())
		f, err := protocol.ReadFrame(stream)
		check(t, err)
		if string(f.Body) != "truncated" || !f.Header.Flags.IsEOF() {
			t.Fatalf("unexpected FIN response: %+v", f)
		}
	})
	t.Run("HalfClose", func(t *testing.T) { halves(t, c, svc) })
	t.Run("IndependentPush", func(t *testing.T) { push(t, c, d, svc) })
	t.Run("Multicast", func(t *testing.T) { multicast(t, c, svc, sessions[7].ConnToken) })
	t.Run("LayeredSDK", func(t *testing.T) { exerciseSDK(t, c, svc, sessions[7].ConnToken) })
	t.Run("ConnectionControl", func(t *testing.T) {
		extra := dial(t, fixture.gateway, "localhost")
		checkConnectionControl(t, g, c, extra, svc)
	})
	t.Run("Cancel", func(t *testing.T) {
		tmp := dial(t, fixture.gateway, "localhost")
		_, err := tmp.Authenticate(t.Context(), []byte("7"))
		check(t, err)
		done := make(chan error, 1)
		go func() { _, err := tmp.Request(t.Context(), 2, 0, []byte("cancel")); done <- err }()
		if await(t, svc.events) != "cancel" {
			t.Fatal("wrong event")
		}
		tmp.Close("canceled")
		if await(t, done) == nil || await(t, svc.events) != "canceled" {
			t.Fatal("missing cancellation")
		}
	})
	t.Run("Reload", func(t *testing.T) {
		reload := func(hot bool, marker string, count int) {
			t.Helper()
			fixture.writeConfig(t, hot)
			check(t, g.cmd.Process.Signal(syscall.SIGHUP))
			g.wait(t, marker, count)
		}
		reload(true, "[RELOAD] applied: 0 SNI name(s), 2 route(s) added", 1)
		request(t, c, 3, "added", "7:added")
		request(t, d, 3, "added", "8:added")
		const unchanged = "[RELOAD] applied: 0 SNI name(s), 0 route(s) added"
		reload(true, unchanged, 1)
		// Compare against the last successful reload. A rejected removal must
		// preserve both the live routes and the baseline of the next diff.
		reload(false, "[RELOAD] configuration reload failed: RouteRemoved", 1)
		request(t, c, 3, "preserved", "7:preserved")
		reload(true, unchanged, 2)
		request(t, d, 3, "preserved", "8:preserved")
		if strings.Count(g.log(), "[NATS] broker ready") != 1 {
			t.Fatal("expected one connection per named backend")
		}
	})
	t.Run("Disconnect", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
		defer cancel()
		outcome := make(chan error, 1)
		go func() { _, err := c.Request(ctx, 2, 0, []byte("hold")); outcome <- err }()
		if await(t, svc.events) != "hold" {
			t.Fatal("request not dispatched")
		}
		fixture.broker.stop(t)
		g.wait(t, "[NATS] broker disconnected", 1)
		var ge *client.GatewayError
		if err := await(t, outcome); !errors.As(err, &ge) {
			t.Fatalf("inflight failure: %v", err)
		}
		if await(t, svc.events) != "canceled" {
			t.Fatal("handler was not canceled")
		}
		request(t, c, 2, "alive", "direct:alive")
		_ = auth.broker(t, fixture.relay, "leaf.pem")
		await(t, a)
		await(t, b)
		g.wait(t, "[NATS] broker ready", 2)
		request(t, c, 0, "restored", "7:restored")
		request(t, d, 0, "restored", "8:restored")
		if svc.changes.Load() != 1 {
			t.Fatal("mutating request replayed")
		}
		// The restarted broker belongs to this subtest. Keep it alive while
		// the gateway flushes the last session-offline notifications.
		t.Run("Shutdown", func(t *testing.T) {
			c.Close("done")
			d.Close("done")
			g.stop(t)
			for len(sessions) > 0 {
				event := await(t, svc.offline)
				online, ok := sessions[event.Realm]
				if !ok || online.ConnToken != event.ConnToken {
					continue // The short-lived client used in Cancel has a different token.
				}
				if event.DestID != online.DestID || event.Sequence <= online.Sequence {
					t.Fatalf("unexpected offline event: %+v", event)
				}
				delete(sessions, event.Realm)
			}
		})
	})
}
