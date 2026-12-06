package im

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestRealIMStoreFlow(t *testing.T) {
	store, err := OpenStore(":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()
	ctx := context.Background()

	aliceHash, aliceSalt, err := hashPassword("AlicePass!2026")
	if err != nil {
		t.Fatalf("hash password: %v", err)
	}
	alice, err := store.Register(ctx, "alice_test", "alice_test", aliceHash, aliceSalt)
	if err != nil {
		t.Fatalf("register Alice: %v", err)
	}
	credential, err := store.Credential(ctx, "alice_test")
	if err != nil {
		t.Fatalf("load credential: %v", err)
	}
	if !verifyPassword("AlicePass!2026", credential.PasswordSalt, credential.PasswordHash) {
		t.Fatal("correct password was rejected")
	}
	if verifyPassword("wrong-password", credential.PasswordSalt, credential.PasswordHash) {
		t.Fatal("wrong password was accepted")
	}

	bobHash, bobSalt, err := hashPassword("BobPass!2026")
	if err != nil {
		t.Fatalf("hash Bob password: %v", err)
	}
	bob, err := store.Register(ctx, "bob_test", "bob_test", bobHash, bobSalt)
	if err != nil {
		t.Fatalf("register Bob: %v", err)
	}

	group, err := store.CreateGroup(ctx, alice, "Store test group", "invite-test")
	if err != nil {
		t.Fatalf("create group: %v", err)
	}
	if _, err := store.History(ctx, bob, group.ID, 100); !errors.Is(err, ErrNotMember) {
		t.Fatalf("history before join: got %v, want ErrNotMember", err)
	}
	if _, err := store.JoinGroup(ctx, bob, group.InviteCode); err != nil {
		t.Fatalf("join group: %v", err)
	}

	message, targets, err := store.SaveMessage(ctx, alice, group.ID, "durable hello")
	if err != nil {
		t.Fatalf("save message: %v", err)
	}
	if len(targets) != 2 || targets[0] != alice.ID || targets[1] != bob.ID {
		t.Fatalf("targets = %v, want [%d %d]", targets, alice.ID, bob.ID)
	}
	history, err := store.History(ctx, bob, group.ID, 100)
	if err != nil {
		t.Fatalf("history after join: %v", err)
	}
	if len(history) != 1 || history[0].ID != message.ID || history[0].Text != "durable hello" {
		t.Fatalf("history = %#v", history)
	}

	_, tokenHash, err := newToken(32)
	if err != nil {
		t.Fatalf("new token: %v", err)
	}
	aliceFirstToken := testConnToken(99)
	aliceSecondToken := testConnToken(100)
	bobToken := testConnToken(101)
	if err := store.SaveSession(ctx, tokenHash, alice.ID, 7, aliceFirstToken, time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("save session: %v", err)
	}
	authenticated, err := store.UserBySession(ctx, tokenHash)
	if err != nil || authenticated.ID != alice.ID {
		t.Fatalf("user by session = %#v, %v", authenticated, err)
	}

	// Presence is connection-level input but user-level aggregation: Alice has two
	// live conn_tokens, so one offline event must not make the user offline.
	for _, session := range []struct {
		hash      []byte
		user      User
		connToken protocol.ConnToken
	}{
		{[]byte("alice-second-session-token-hash"), alice, aliceSecondToken},
		{[]byte("bob-session-token-hash"), bob, bobToken},
	} {
		if err := store.SaveSession(ctx, session.hash, session.user.ID, 7, session.connToken, time.Now().Add(time.Hour)); err != nil {
			t.Fatalf("save presence session: %v", err)
		}
	}
	for _, event := range []protocol.SessionLifecycle{
		{Realm: 7, ConnToken: aliceFirstToken, DestID: alice.ID, ConnectedAt: 10, OccurredAt: 11, Sequence: 1},
		{Realm: 7, ConnToken: aliceSecondToken, DestID: alice.ID, ConnectedAt: 12, OccurredAt: 13, Sequence: 1},
		{Realm: 7, ConnToken: bobToken, DestID: bob.ID, ConnectedAt: 14, OccurredAt: 15, Sequence: 1},
	} {
		if err := store.ApplyPresence(ctx, event, true, time.Minute); err != nil {
			t.Fatalf("online event: %v", err)
		}
	}
	presence, err := store.GroupPresence(ctx, alice, group.ID)
	if err != nil || len(presence) != 2 || presence[0].OnlineSessions != 2 || presence[1].OnlineSessions != 1 {
		t.Fatalf("initial presence = %#v, %v", presence, err)
	}
	if err := store.ApplyPresence(ctx, protocol.SessionLifecycle{Realm: 7, ConnToken: aliceFirstToken, DestID: alice.ID, OccurredAt: 20, Sequence: 2}, false, time.Minute); err != nil {
		t.Fatalf("first Alice offline: %v", err)
	}
	presence, _ = store.GroupPresence(ctx, alice, group.ID)
	if !presence[0].Online || presence[0].OnlineSessions != 1 {
		t.Fatalf("Alice should remain online through second session: %#v", presence[0])
	}
	if err := store.ApplyPresence(ctx, protocol.SessionLifecycle{Realm: 7, ConnToken: aliceSecondToken, DestID: alice.ID, OccurredAt: 21, Sequence: 3}, false, time.Minute); err != nil {
		t.Fatalf("second Alice offline: %v", err)
	}
	presence, _ = store.GroupPresence(ctx, alice, group.ID)
	if presence[0].Online || presence[0].OnlineSessions != 0 {
		t.Fatalf("Alice should be offline after all sessions close: %#v", presence[0])
	}

	// 生命周期事件使用不同 QUIC 流，较旧的 online 可能在较新的 offline 之后到达。
	// sequence 必须让这次迟到保持幂等，不能把已经离线的会话重新点亮。
	if err := store.ApplyPresence(ctx, protocol.SessionLifecycle{
		Realm: 7, ConnToken: aliceSecondToken, DestID: alice.ID, OccurredAt: 19, Sequence: 2,
	}, true, time.Minute); err != nil {
		t.Fatalf("delayed Alice online: %v", err)
	}
	presence, _ = store.GroupPresence(ctx, alice, group.ID)
	if presence[0].Online || presence[0].OnlineSessions != 0 {
		t.Fatalf("stale online event must not resurrect Alice: %#v", presence[0])
	}

	// Gateway 进程崩溃时无法发送 offline；租约到期必须让该连接自然退出在线聚合。
	if _, err := store.db.ExecContext(ctx,
		`UPDATE presence_sessions SET lease_expires_at = ? WHERE conn_token = ?`,
		time.Now().Add(-time.Second).Unix(), bobToken[:],
	); err != nil {
		t.Fatalf("expire Bob lease: %v", err)
	}
	presence, _ = store.GroupPresence(ctx, alice, group.ID)
	if presence[1].Online || presence[1].OnlineSessions != 0 {
		t.Fatalf("expired lease must make Bob offline: %#v", presence[1])
	}
}

// testConnToken keeps protocol identities visually compact without weakening the
// production type: even tests must treat a connection token as an opaque 128-bit value.
func testConnToken(suffix byte) protocol.ConnToken {
	var token protocol.ConnToken
	token[len(token)-1] = suffix
	return token
}
