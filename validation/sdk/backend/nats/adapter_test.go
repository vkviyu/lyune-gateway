package natsbackend

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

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
	if got, ok := gatewayBase(prefix, reply); !ok || got != base {
		t.Fatalf("gateway base = %q", got)
	}
	for _, v := range []string{reply + ".stop", "a" + reply, strings.Replace(reply, ".r.", ".p.", 1), strings.Replace(reply, session, "*", 1), reply[:len(reply)-1] + ">", reply[:len(reply)-1] + "_"} {
		if _, ok := gatewayBase(prefix, v); ok {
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

func TestPendingBudgetAndRequestFIN(t *testing.T) {
	s := &server{cfg: Config{MaxPendingMessages: 2, MaxPendingBytes: 8, IdleTimeout: time.Minute}, streams: make(map[string]*stream)}
	newStream := func(target string) *stream {
		ctx, cancel := context.WithCancelCause(t.Context())
		x := &stream{server: s, target: target, ctx: ctx, cancel: cancel, input: make(chan *protocol.Frame, 2), timer: time.AfterFunc(time.Minute, func() { cancel(context.DeadlineExceeded) })}
		s.streams[target] = x
		return x
	}
	first, second := newStream("a"), newStream("b")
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
