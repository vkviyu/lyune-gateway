package reactor

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestAuthenticationSeparatesDenialFromFailure(t *testing.T) {
	body := make([]byte, protocol.AuthContextSize)
	binary.BigEndian.PutUint16(body, 65535)
	body[2], body[17] = 3, 9
	open, err := protocol.NewOpen(protocol.DestGateway, 0, protocol.ControlAuthRequest, protocol.ResponseRequired, protocol.FlagEOF, append(body, []byte("opaque")...))
	if err != nil {
		t.Fatal(err)
	}
	app := New()
	reply, err := app.authResponse(t.Context(), open)
	if err != nil || reply.Header.RouteKey != protocol.ControlAuthFailure {
		t.Fatalf("unconfigured auth %v, %v", reply, err)
	}

	var authErr error
	calls := 0
	app.HandleAuth(func(ctx context.Context, r AuthRequest) (AuthGrant, error) {
		calls++
		if r.Realm != 65535 || r.ConnToken[0] != 3 || r.ConnToken[15] != 9 || string(r.Credentials) != "opaque" {
			t.Fatalf("wrong request %+v", r)
		}
		return AuthGrant{DestID: 5, TTLSeconds: 30, Opaque: []byte("profile")}, authErr
	})
	reply, err = app.authResponse(t.Context(), open)
	if err != nil || reply.Header.RouteKey != protocol.ControlAuthSuccess || reply.Header.Response != protocol.ResponseNone || !reply.Header.Flags.IsEOF() {
		t.Fatalf("grant: %+v, %v", reply, err)
	}
	id, ttl, opaque, err := protocol.ParseAuthGrant(reply.Body)
	if err != nil || id != 5 || ttl != 30 || string(opaque) != "profile" {
		t.Fatalf("grant: %d %d %q %v", id, ttl, opaque, err)
	}
	authErr = fmt.Errorf("wrapped: %w", Deny("login rejected"))
	reply, err = app.authResponse(t.Context(), open)
	if err != nil || reply.Header.RouteKey != protocol.ControlAuthFailure || string(reply.Body) != "login rejected" {
		t.Fatalf("denial: %v, %v", reply, err)
	}
	authErr = errors.New("private storage error")
	reply, err = app.authResponse(t.Context(), open)
	if !errors.Is(err, authErr) || reply != nil {
		t.Fatalf("internal error leaked: %+v, %v", reply, err)
	}
	open.Body = open.Body[:protocol.AuthContextSize-1]
	reply, err = app.authResponse(t.Context(), open)
	if err != nil || reply.Header.RouteKey != protocol.ControlAuthFailure || calls != 3 {
		t.Fatalf("incomplete auth reached handler: %d, %v", calls, err)
	}
}

func TestServiceAndControlAreSeparate(t *testing.T) {
	app := New()
	var services, fallbacks, events int
	app.HandleService(1, protocol.ControlSessionOnline, func(_ context.Context, r Request) ([]byte, error) {
		services++
		if r.Response != protocol.ResponseNone {
			t.Fatal("unexpected request mode")
		}
		return []byte("discarded"), nil
	})
	app.HandleFallback(func(_ context.Context, _ *backend.Exchange) error { fallbacks++; return nil })
	app.HandleLifecycle(func(_ context.Context, event protocol.SessionLifecycle, online bool) error {
		if event.Realm != 7 || online != (events == 0) {
			t.Fatalf("bad lifecycle %+v %v", event, online)
		}
		events++
		return nil
	})
	dispatch := func(dest protocol.DestKind, key uint8, mode protocol.ResponseMode, flags protocol.Flags) error {
		body := make([]byte, protocol.LifecycleSize)
		binary.BigEndian.PutUint16(body, 7)
		f, err := protocol.NewOpen(dest, 1, key, mode, flags, body)
		if err != nil {
			return err
		}
		return app.dispatch(t.Context(), &backend.Exchange{Open: f})
	}
	for _, dest := range []protocol.DestKind{protocol.DestService, protocol.DestGateway} {
		for _, key := range []uint8{protocol.ControlSessionOnline, protocol.ControlSessionOffline} {
			if err := dispatch(dest, key, protocol.ResponseNone, protocol.FlagEOF); err != nil {
				t.Fatal(err)
			}
		}
		if err := dispatch(dest, protocol.ControlSessionOnline, protocol.ResponseNone, 0); err == nil {
			t.Fatal("fragment accepted")
		}
	}
	if err := dispatch(protocol.DestGateway, protocol.ControlSessionOnline, protocol.ResponseRequired, protocol.FlagEOF); err == nil {
		t.Fatal("lifecycle allowed a response")
	}
	if err := dispatch(protocol.DestGateway, 255, protocol.ResponseNone, protocol.FlagEOF); err == nil {
		t.Fatal("control reached service fallback")
	}
	if services != 1 || fallbacks != 1 || events != 2 {
		t.Fatalf("service %d, fallback %d, lifecycle %d", services, fallbacks, events)
	}
}
