//go:build sdkinterop

package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// TestGoSDKIM runs against the isolated gateway and SQLite Reactor started by
// validation/run-client-sdk-im.sh. Only the application knows the IM schema.
func TestGoSDKIM(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	pem, err := os.ReadFile(os.Getenv("SDK_CA"))
	requireIM(t, err)
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatal("no test CA")
	}
	auto := client.DialConfig{
		Address:    "127.0.0.1:" + os.Getenv("SDK_RAW_PORT"),
		WSS:        &client.WSSConfig{URL: os.Getenv("SDK_WSS_URL"), Origin: "http://localhost:5173"},
		ServerName: "localhost", RootCAs: pool, KeepAlivePeriod: 250 * time.Millisecond,
	}
	onlyWSS := auto
	onlyWSS.Address = ""
	blocked := auto
	// A bound UDP socket deliberately never answers; no external network needed.
	sink, err := net.ListenPacket("udp4", "127.0.0.1:0")
	requireIM(t, err)
	defer sink.Close()
	blocked.Address = sink.LocalAddr().String()
	blocked.QUICAttemptTimeout = 150 * time.Millisecond

	suffix := strings.ToLower(rand.Text()[:8])
	secret := rand.Text()
	a := dialIM(t, ctx, auto, client.TransportQUIC, false)
	waitForAuthRoute(t, ctx, a.Client, "probe_"+suffix, secret)
	b := dialIM(t, ctx, onlyWSS, client.TransportWSS, false)
	c := dialIM(t, ctx, blocked, client.TransportWSS, true)
	for name, user := range map[string]*imClient{"raw": a, "wss": b, "fallback": c} {
		user.admit(t, ctx, "register", "go_"+name+"_"+suffix, secret)
	}
	if a.id == b.id || a.id == c.id || b.id == c.id {
		t.Fatal("users must have distinct destination IDs")
	}
	denied := dialIM(t, ctx, blocked, client.TransportWSS, true)
	_, err = denied.Authenticate(ctx, credentials(t, "login", "go_raw_"+suffix, rand.Text()))
	var rejection *client.AuthError
	if !errors.As(err, &rejection) || rejection.Reason != "invalid username or password" || denied.Status().DestID != 0 {
		t.Fatalf("expected an authentication denial on WSS: %v", err)
	}
	denied.Close("denied")
	t.Log("QUIC preferred, WSS direct, UDP timeout to WSS, authentication success and denial verified")

	group := a.command(t, ctx, "create_group", fields{"name": "Go SDK " + suffix}).Group
	if group.ID == 0 || group.InviteCode == "" {
		t.Fatal("missing group identity")
	}
	for _, u := range []*imClient{b, c} {
		u.command(t, ctx, "join_group", fields{"invite_code": group.InviteCode})
	}
	var sent []imMessage
	send := func(sender *imClient, text string, receivers ...*imClient) {
		t.Helper()
		message := sender.command(t, ctx, "send_message", fields{"group_id": group.ID, "text": text}).Message
		if message.ID == 0 || message.Text != text || message.GroupID != group.ID {
			t.Fatal("wrong send acknowledgement")
		}
		for _, r := range receivers {
			r.expectPush(t, ctx, message)
		}
		sent = append(sent, message)
	}
	send(a, "QUIC → WSS "+suffix, b, c)
	send(b, "WSS → QUIC "+suffix, a, c)
	send(c, "fallback → both "+suffix, a, b)
	sent = append(sent, concurrentMessages(t, ctx, group.ID, a, b, c)...)
	requireIM(t, c.SendNoResponse(ctx, 1, 2, marshalIM(t, fields{"type": "typing", "token": c.token, "group_id": group.ID})))
	// Reconnect explicitly. Session credentials and message reconciliation are
	// application concerns; the SDK never replays earlier requests on a new link.
	c.Close("network change")
	send(b, "offline "+suffix, a)
	reconnected := dialIM(t, ctx, auto, client.TransportQUIC, false)
	reconnected.admit(t, ctx, "login", "go_fallback_"+suffix, secret)
	if reconnected.id != c.id {
		t.Fatal("changed identity after reconnect")
	}
	send(reconnected, "back online "+suffix, a, b)
	send(b, "live again "+suffix, reconnected, a)
	for _, u := range []*imClient{a, b, reconnected} {
		history := u.command(t, ctx, "history", fields{"group_id": group.ID}).Messages
		if len(history) != len(sent) {
			t.Fatalf("history has %d messages, expected %d", len(history), len(sent))
		}
		for i, m := range sent {
			if history[i] != m {
				t.Fatalf("history[%d] = %v, expected %v", i, history[i], m)
			}
		}
	}
	t.Logf("mixed group, bidirectional pushes, no-response typing, login after reconnect and %d ordered messages per user verified", len(sent))
	for _, u := range []*imClient{a, b} {
		exerciseIMStream(t, ctx, u.Client)
	}
}

type fields map[string]any

type imMessage struct {
	ID      uint64 `json:"id"`
	Text    string `json:"text"`
	GroupID uint64 `json:"group_id"`
}

type imResponse struct {
	OK    bool   `json:"ok"`
	Error string `json:"error"`
	Type  string `json:"type"`
	Group struct {
		ID         uint64 `json:"id"`
		InviteCode string `json:"invite_code"`
	} `json:"group"`
	Message  imMessage   `json:"message"`
	Messages []imMessage `json:"messages"`
}

type imClient struct {
	*client.Client
	id       uint64
	token    string
	pushes   chan client.Push
	failures chan error
}

func dialIM(t *testing.T, ctx context.Context, cfg client.DialConfig, want client.Transport, fallback bool) *imClient {
	t.Helper()
	u := &imClient{pushes: make(chan client.Push, 64), failures: make(chan error, 4)}
	c, err := client.Dial(ctx, cfg, client.Options{
		OnPush: func(p client.Push) {
			select {
			case u.pushes <- p:
			case <-ctx.Done():
			}
		},
		OnError: func(err error) {
			select {
			case u.failures <- err:
			case <-ctx.Done():
			}
		},
	})
	requireIM(t, err)
	t.Cleanup(func() { c.Close("test done") })
	status := c.Status()
	if c.Transport() != want || !status.Connected || (status.FallbackReason != "") != fallback {
		t.Fatalf("unexpected connection: %+v", status)
	}
	u.Client = c
	return u
}

func waitForAuthRoute(t *testing.T, ctx context.Context, c *client.Client, name, password string) {
	t.Helper()
	probe := credentials(t, "login", name, password)
	// Readiness of the listener need not imply readiness of the auth route.
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	for {
		_, err := c.Authenticate(ctx, probe)
		var denied *client.AuthError
		if !errors.As(err, &denied) {
			t.Fatalf("unexpected authentication probe result: %v", err)
		}
		switch denied.Reason {
		case "invalid username or password":
			return
		case "authentication service unavailable":
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(50 * time.Millisecond):
			}
		default:
			t.Fatal(err)
		}
	}
}

func (u *imClient) admit(t *testing.T, ctx context.Context, action, name, password string) {
	t.Helper()
	grant, err := u.Authenticate(ctx, credentials(t, action, name, password))
	requireIM(t, err)
	var session struct {
		Token string `json:"token"`
	}
	requireIM(t, json.Unmarshal(grant.Opaque, &session))
	if grant.DestID == 0 || grant.DestID != u.Status().DestID || session.Token == "" {
		t.Fatal("invalid grant")
	}
	u.id, u.token = grant.DestID, session.Token
}

func credentials(t *testing.T, action, name, password string) []byte {
	t.Helper()
	return marshalIM(t, fields{"action": action, "username": name, "password": password})
}

func (u *imClient) command(t *testing.T, ctx context.Context, kind string, cmd fields) imResponse {
	t.Helper()
	cmd["token"], cmd["type"] = u.token, kind
	body, err := u.Request(ctx, 1, 2, marshalIM(t, cmd))
	requireIM(t, err)
	var result imResponse
	requireIM(t, json.Unmarshal(body, &result))
	if !result.OK {
		t.Fatalf("%s: %s", kind, result.Error)
	}
	return result
}

// Each user sends concurrently. Replies and pushes on separate streams
// may arrive in different orders. The committed IDs determine history order.
func concurrentMessages(t *testing.T, ctx context.Context, group uint64, users ...*imClient) []imMessage {
	t.Helper()
	type reply struct {
		expected string
		body     []byte
		err      error
	}
	results := make(chan reply, 8*len(users))
	for _, u := range users {
		for i := range 8 {
			text := fmt.Sprintf("user-%d concurrent-%d", u.id, i)
			cmd := marshalIM(t, fields{"type": "send_message", "token": u.token, "group_id": group, "text": text})
			go func() {
				body, err := u.Request(ctx, 1, 2, cmd)
				results <- reply{text, body, err}
			}()
		}
	}
	batch := make([]imMessage, cap(results))
	for i := range batch {
		r := <-results
		requireIM(t, r.err)
		var ack imResponse
		requireIM(t, json.Unmarshal(r.body, &ack))
		if !ack.OK || ack.Message.ID == 0 || ack.Message.GroupID != group || ack.Message.Text != r.expected {
			t.Fatalf("wrong concurrent receipt for %q: %v %s", r.expected, ack.Message, ack.Error)
		}
		batch[i] = ack.Message
	}
	for _, u := range users {
		u.expectPush(t, ctx, batch...)
	}
	slices.SortFunc(batch, func(a, b imMessage) int { return cmp.Compare(a.ID, b.ID) })
	return batch
}

func (u *imClient) expectPush(t *testing.T, ctx context.Context, messages ...imMessage) {
	t.Helper()
	missing := make(map[uint64]imMessage, len(messages))
	for _, m := range messages {
		missing[m.ID] = m
	}
	if len(missing) != len(messages) {
		t.Fatal("duplicate message ID")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for len(missing) != 0 {
		select {
		case err := <-u.failures:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatalf("%s user %d missing %d pushes: %v", u.Transport(), u.id, len(missing), ctx.Err())
		case <-u.Closed():
			t.Fatal(u.CloseCause())
		case p := <-u.pushes:
			var e imResponse
			requireIM(t, json.Unmarshal(p.Payload, &e))
			if want, ok := missing[e.Message.ID]; ok && e.Type == "message" {
				if e.Message != want {
					t.Fatalf("push %v does not match acknowledgement %v", e.Message, want)
				}
				delete(missing, e.Message.ID)
			}
		}
	}
}

func exerciseIMStream(t *testing.T, ctx context.Context, c *client.Client) {
	t.Helper()
	s, err := c.OpenStream(ctx, 1, 0, []byte("head"), client.StreamOptions{})
	requireIM(t, err)
	defer s.Close()
	expectEcho := func(body []byte) {
		t.Helper()
		chunk, err := s.Recv()
		requireIM(t, err)
		if !bytes.Equal(chunk, append([]byte("echo: "), body...)) {
			t.Fatalf("wrong %s echo for %d bytes", c.Transport(), len(body))
		}
	}
	expectEcho([]byte("head"))
	payload := bytes.Repeat([]byte("x"), 16384)
	for i := range 18 {
		payload[0] = byte(i)
		requireIM(t, s.Send(payload))
		expectEcho(payload)
	}
	requireIM(t, s.End([]byte("end")))
	expectEcho([]byte("end"))
	if _, err = s.Recv(); err != io.EOF {
		t.Fatalf("expected final EOF, got %v", err)
	}

	aborted, cancel := context.WithCancel(ctx)
	defer cancel()
	pending, err := c.OpenStream(aborted, 1, 0, []byte("cancel"), client.StreamOptions{})
	requireIM(t, err)
	defer pending.Close()
	_, err = pending.Recv()
	requireIM(t, err)
	cancel()
	if _, err = pending.Recv(); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
	_, err = c.Request(ctx, 255, 255, nil)
	var gateway *client.GatewayError
	if !errors.As(err, &gateway) {
		t.Fatalf("expected missing route rejection, got %v", err)
	}
	requireIM(t, c.Heartbeat(ctx))
	// This OPEN reaches the protocol limit and crosses multiple TLS records.
	largest := bytes.Repeat([]byte{0xa5}, protocol.MaxBodySize)
	echoed, err := c.Ping(ctx, largest)
	requireIM(t, err)
	if !bytes.Equal(echoed, largest) {
		t.Fatalf("%s maximum OPEN did not round trip", c.Transport())
	}
	const calls = 24
	result := make(chan error, calls)
	for i := range calls {
		go func() {
			tag := fmt.Sprintf("ping-%d", i)
			echo, err := c.Ping(ctx, []byte(tag))
			if err == nil && string(echo) != tag {
				err = fmt.Errorf("received %q instead of %q", echo, tag)
			}
			result <- err
		}()
	}
	for range calls {
		requireIM(t, <-result)
	}
	t.Logf("%s duplex %d bytes, cancellation, gateway rejection, heartbeat, maximum OPEN and %d parallel pings verified", c.Transport(), 18*len(payload), calls)
}

func marshalIM(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	requireIM(t, err)
	return data
}

func requireIM(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
