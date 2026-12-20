package natsbackend

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestConfigRequiresExplicitRoutesAndBounds(t *testing.T) {
	route := Route{Realm: 65535, Group: 255, RouteKey: 254}
	base := Config{URL: "nats://localhost:4222", SubjectPrefix: "office.tenant-a", Routes: []Route{route}}
	if err := base.defaults(); err != nil {
		t.Fatal(err)
	}
	if base.Queue == "" || base.IdleTimeout <= time.Minute || base.MaxBufferedFrames > base.MaxPendingMessages {
		t.Fatal("invalid default limits")
	}
	if name := route.subject(base.SubjectPrefix); name != "office.tenant-a.req.65535.255.254" {
		t.Fatal(name)
	}
	for _, bad := range []string{"", ".test", "x..y", "test.", ">", "test.*", "a b", "$SYS", "x\x00y", strings.Repeat("a", 65)} {
		cfg := base
		cfg.SubjectPrefix = bad
		if cfg.defaults() == nil {
			t.Fatalf("accepted prefix %q", bad)
		}
		cfg = base
		if bad != "" {
			cfg.Queue = bad
			if cfg.defaults() == nil {
				t.Fatalf("accepted queue %q", bad)
			}
		}
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.Routes = nil }, func(c *Config) { c.Routes = []Route{route, route} },
		func(c *Config) { c.MaxInFlight = -1 }, func(c *Config) { c.MaxPendingBytes = -1 },
		func(c *Config) { c.IdleTimeout = -1 }, func(c *Config) { c.ReconnectWait = -1 },
	} {
		cfg := base
		change(&cfg)
		if cfg.defaults() == nil {
			t.Fatalf("accepted invalid config: %+v", cfg)
		}
	}
}

func TestGatewayReturnAddressIsScoped(t *testing.T) {
	const prefix = "office.live"
	const session = "0123456789abcdef0123456789abcdef"
	const route = "abcdef0123456789abcdef0123456789"
	const base = prefix + ".gw." + session + "." + route
	const reply = base + ".r.0000000000000100"
	addr, ok := parseGatewayAddress(prefix, reply)
	if !ok || addr.push(session) != base+".p."+session {
		t.Fatalf("invalid push address: %v", addr)
	}
	if remote := (&server{}).peer(addr).RemoteAddr(); remote != prefix+".gw."+session {
		t.Fatalf("unexpected peer identity %q", remote)
	}
	for _, v := range []string{
		reply + ".stop", "a" + reply, strings.Replace(reply, ".r.", ".p.", 1),
		strings.Replace(reply, session, "*", 1), reply[:len(reply)-1] + ">", reply[:len(reply)-1] + "_",
		strings.Replace(reply, route, strings.ToUpper(route), 1), strings.Replace(reply, route, route+".extra", 1),
		strings.Replace(reply, session, session[:len(session)-1], 1), base + ".r.", reply + "0",
	} {
		if _, ok := parseGatewayAddress(prefix, v); ok {
			t.Fatalf("accepted reply %q", v)
		}
	}
}

func TestRouteValidatesControlRealmAndServiceRoute(t *testing.T) {
	route := Route{Realm: 9, Group: 1, RouteKey: 7}
	service, _ := protocol.NewOpen(protocol.DestService, 1, 7, protocol.ResponseRequired, protocol.FlagEOF, nil)
	if !route.accepts(service) {
		t.Fatal("expected service route")
	}
	service.Header.RouteKey = 8
	if route.accepts(service) {
		t.Fatal("route mismatch")
	}
	body := make([]byte, protocol.AuthContextSize)
	binary.BigEndian.PutUint16(body, 9)
	auth, _ := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlAuthRequest, protocol.ResponseRequired, protocol.FlagEOF, body)
	if !route.accepts(auth) {
		t.Fatal("authentication must use the subscription, not a header service key")
	}
	binary.BigEndian.PutUint16(body, 10)
	if route.accepts(auth) {
		t.Fatal("accepted foreign auth context")
	}
}

func testSession(t *testing.T) *server {
	t.Helper()
	return &server{
		ctx: t.Context(), inbox: "test.in.session.",
		cfg:     Config{MaxInFlight: 2, MaxBufferedFrames: 2, MaxPendingMessages: 2, MaxPendingBytes: 8, IdleTimeout: time.Minute},
		streams: make(map[string]*stream), reports: make(map[string]deliveryReport),
	}
}

func TestPendingBudgetAndRequestFIN(t *testing.T) {
	s := testSession(t)
	first, second := s.admit(Route{}, "a", false), s.admit(Route{}, "b", false)
	if first == nil || second == nil || s.admit(Route{}, "c", false) != nil {
		t.Fatal("admission did not respect the shared in-flight limit")
	}
	data, _ := protocol.NewData(0, []byte("body"))
	if !first.enqueue(data) || second.enqueue(data) {
		t.Fatal("byte limit did not cover both streams")
	}
	if f, err := first.ReadData(); err != nil || f != data {
		t.Fatalf("read %v, %v", f, err)
	}
	if !second.enqueue(data) || !first.enqueue(nil) || first.enqueue(data) {
		t.Fatal("invalid DATA/FIN sequence")
	}
	if _, err := first.ReadData(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("raw FIN: %v", err)
	}
	first.finish()
	second.finish()
	if s.pending != 0 || s.bytes != 0 || len(s.streams) != 0 {
		t.Fatalf("leaked %d messages, %d bytes", s.pending, s.bytes)
	}
}

func TestStreamDeadlineAndSessionShutdown(t *testing.T) {
	s := testSession(t)
	r := Route{Realm: 7, Group: 1, RouteKey: 2}
	x := s.admit(r, "a", false)
	if got, ok := RouteFromContext(x.ctx); !ok || got != r {
		t.Fatal("lost the route during admission")
	}
	// Invoke a stale callback after the deadline has been refreshed.
	data, _ := protocol.NewData(0, []byte("a"))
	if !x.enqueue(data) {
		t.Fatal("initial DATA rejected")
	}
	x.expire()
	if x.ctx.Err() != nil {
		t.Fatal("a stale timer aborted a live stream")
	}
	x.receive("other.reply", nil)
	if x.ctx.Err() != nil {
		t.Fatal("a foreign reply canceled the stream")
	}
	x.receive("", nil)
	if !errors.Is(context.Cause(x.ctx), context.Canceled) {
		t.Fatal("cancellation did not reach the application")
	}
	x.finish()
	// A late timer cannot publish a RESET after the stream has retired.
	x.expire()
	s.handlers.Wait()
	if s.pending != 0 || s.bytes != 0 {
		t.Fatal("abandoned upload still holds message credit")
	}
	s.closing = true
	if s.admit(r, "b", true) != nil {
		t.Fatal("a closing session accepted a new handler")
	}
	if _, err := s.registerReport("b"); !errors.Is(err, context.Canceled) {
		t.Fatalf("registered a report during shutdown: %v", err)
	}
}

func TestDeliveryReportLifetime(t *testing.T) {
	s := testSession(t)
	s.cfg.MaxInFlight = 1
	report, err := s.registerReport("r")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.registerReport("extra"); err == nil {
		t.Fatal("accepted a report beyond the configured limit")
	}
	f, _ := protocol.NewData(protocol.FlagEOF, []byte("ok"))
	data, _ := protocol.MarshalFrame(f)
	s.continueStream(&nats.Msg{Subject: "r", Reply: "unexpected", Data: []byte("ignored")})
	s.continueStream(&nats.Msg{Subject: "r", Data: data})
	s.continueStream(&nats.Msg{Subject: "r", Data: nil}) // Duplicate must not block.
	got, err := report.wait(t.Context(), s.ctx, time.Second)
	if err != nil || string(got.Body) != "ok" {
		t.Fatalf("unexpected report %v, %v", got, err)
	}
	s.removeReport("r")
	report.deliver(data) // Simulate a callback that raced with removal.
	if len(s.reports) != 0 {
		t.Fatal("report slot leaked")
	}
	invalid, err := s.registerReport("next")
	if err != nil {
		t.Fatal(err)
	}
	defer s.removeReport("next")
	invalid.deliver(nil)
	if _, err := invalid.wait(t.Context(), s.ctx, time.Second); err == nil {
		t.Fatal("accepted an invalid delivery report")
	}
}
