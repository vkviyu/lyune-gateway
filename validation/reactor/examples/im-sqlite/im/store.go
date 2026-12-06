package im

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

var (
	ErrUsernameTaken  = errors.New("username is already registered")
	ErrInvalidLogin   = errors.New("invalid username or password")
	ErrInvalidSession = errors.New("session is invalid or expired")
	ErrGroupNotFound  = errors.New("group not found")
	ErrNotMember      = errors.New("not a group member")
)

type User struct {
	ID       uint64 `json:"id"`
	Username string `json:"username"`
}

type Group struct {
	ID         uint64 `json:"id"`
	Name       string `json:"name"`
	InviteCode string `json:"invite_code"`
	OwnerID    uint64 `json:"owner_id"`
	JoinedAt   string `json:"joined_at,omitempty"`
}

type Message struct {
	ID        uint64 `json:"id"`
	GroupID   uint64 `json:"group_id"`
	Sender    User   `json:"sender"`
	Text      string `json:"text"`
	CreatedAt string `json:"created_at"`
}

type Presence struct {
	User           User `json:"user"`
	Online         bool `json:"online"`
	OnlineSessions int  `json:"online_sessions"`
}

type credential struct {
	User
	PasswordHash []byte
	PasswordSalt []byte
}

type Store struct {
	db *sql.DB
}

func OpenStore(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// A single writer is sufficient for the validation app and makes SQLite's
	// transaction ordering deterministic under the pressure scenario.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	store := &Store{db: db}
	if err := store.migrate(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate(ctx context.Context) error {
	statements := []string{
		`PRAGMA foreign_keys = ON`,
		`PRAGMA journal_mode = WAL`,
		`PRAGMA busy_timeout = 5000`,
		`CREATE TABLE IF NOT EXISTS users (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			username TEXT NOT NULL,
			username_key TEXT NOT NULL UNIQUE,
			password_hash BLOB NOT NULL,
			password_salt BLOB NOT NULL,
			created_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS sessions (
			token_hash BLOB PRIMARY KEY,
			user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
			realm INTEGER NOT NULL,
			conn_token BLOB NOT NULL CHECK(length(conn_token) = 16),
			created_at INTEGER NOT NULL,
			expires_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS sessions_user_id ON sessions(user_id)`,
		`CREATE INDEX IF NOT EXISTS sessions_expires_at ON sessions(expires_at)`,
		`CREATE TABLE IF NOT EXISTS presence_sessions (
			conn_token BLOB PRIMARY KEY CHECK(length(conn_token) = 16),
			user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
			realm INTEGER NOT NULL,
			connected_at INTEGER NOT NULL,
			occurred_at INTEGER NOT NULL,
			sequence INTEGER NOT NULL,
			lease_expires_at INTEGER NOT NULL,
			online INTEGER NOT NULL,
			reason INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS presence_sessions_user_online ON presence_sessions(user_id, online)`,
		`CREATE TABLE IF NOT EXISTS chat_groups (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			invite_code TEXT NOT NULL UNIQUE,
			owner_user_id INTEGER NOT NULL REFERENCES users(id),
			created_at INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS group_members (
			group_id INTEGER NOT NULL REFERENCES chat_groups(id) ON DELETE CASCADE,
			user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
			joined_at INTEGER NOT NULL,
			PRIMARY KEY (group_id, user_id)
		)`,
		`CREATE INDEX IF NOT EXISTS group_members_user_id ON group_members(user_id)`,
		`CREATE TABLE IF NOT EXISTS messages (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			group_id INTEGER NOT NULL REFERENCES chat_groups(id) ON DELETE CASCADE,
			sender_user_id INTEGER NOT NULL REFERENCES users(id),
			body TEXT NOT NULL,
			created_at INTEGER NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS messages_group_id_id ON messages(group_id, id)`,
	}
	for _, statement := range statements {
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("sqlite migration: %w", err)
		}
	}
	return nil
}

func (s *Store) Register(ctx context.Context, username, usernameKey string, passwordHash, salt []byte) (User, error) {
	var exists int
	if err := s.db.QueryRowContext(ctx, `SELECT 1 FROM users WHERE username_key = ?`, usernameKey).Scan(&exists); err == nil {
		return User{}, ErrUsernameTaken
	} else if !errors.Is(err, sql.ErrNoRows) {
		return User{}, err
	}

	result, err := s.db.ExecContext(ctx,
		`INSERT INTO users(username, username_key, password_hash, password_salt, created_at) VALUES(?, ?, ?, ?, ?)`,
		username, usernameKey, passwordHash, salt, time.Now().Unix(),
	)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique") {
			return User{}, ErrUsernameTaken
		}
		return User{}, fmt.Errorf("insert user: %w", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return User{}, err
	}
	return User{ID: uint64(id), Username: username}, nil
}

func (s *Store) Credential(ctx context.Context, usernameKey string) (credential, error) {
	var value credential
	var id int64
	err := s.db.QueryRowContext(ctx,
		`SELECT id, username, password_hash, password_salt FROM users WHERE username_key = ?`, usernameKey,
	).Scan(&id, &value.Username, &value.PasswordHash, &value.PasswordSalt)
	if errors.Is(err, sql.ErrNoRows) {
		return credential{}, ErrInvalidLogin
	}
	if err != nil {
		return credential{}, err
	}
	value.ID = uint64(id)
	return value, nil
}

func (s *Store) SaveSession(ctx context.Context, tokenHash []byte, userID uint64, realm uint16, connToken protocol.ConnToken, expiresAt time.Time) error {
	_, _ = s.db.ExecContext(ctx, `DELETE FROM sessions WHERE expires_at <= ?`, time.Now().Unix())
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO sessions(token_hash, user_id, realm, conn_token, created_at, expires_at) VALUES(?, ?, ?, ?, ?, ?)`,
		tokenHash, int64(userID), int64(realm), connToken[:], time.Now().Unix(), expiresAt.Unix(),
	)
	if err != nil {
		return fmt.Errorf("save session: %w", err)
	}
	return nil
}

func (s *Store) UserBySession(ctx context.Context, tokenHash []byte) (User, error) {
	var user User
	var id int64
	err := s.db.QueryRowContext(ctx, `
		SELECT u.id, u.username
		FROM sessions s JOIN users u ON u.id = s.user_id
		WHERE s.token_hash = ? AND s.expires_at > ?`, tokenHash, time.Now().Unix(),
	).Scan(&id, &user.Username)
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, ErrInvalidSession
	}
	if err != nil {
		return User{}, err
	}
	user.ID = uint64(id)
	return user, nil
}

func (s *Store) ApplyPresence(ctx context.Context, event protocol.SessionLifecycle, online bool, lease time.Duration) error {
	if event.Sequence == 0 {
		return errors.New("presence sequence must be greater than zero")
	}
	if lease <= 0 {
		return errors.New("presence lease must be greater than zero")
	}
	var authenticatedUser int64
	err := s.db.QueryRowContext(ctx,
		`SELECT user_id FROM sessions WHERE conn_token = ? AND realm = ? AND user_id = ? LIMIT 1`,
		event.ConnToken[:], int64(event.Realm), int64(event.DestID),
	).Scan(&authenticatedUser)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvalidSession
	}
	if err != nil {
		return err
	}
	leaseExpiresAt := int64(0)
	if online {
		leaseExpiresAt = time.Now().Add(lease).Unix()
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO presence_sessions(conn_token, user_id, realm, connected_at, occurred_at, sequence, lease_expires_at, online, reason)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(conn_token) DO UPDATE SET
			user_id = excluded.user_id,
			realm = excluded.realm,
			connected_at = excluded.connected_at,
			occurred_at = excluded.occurred_at,
			sequence = excluded.sequence,
			lease_expires_at = excluded.lease_expires_at,
			online = excluded.online,
			reason = excluded.reason
		WHERE excluded.sequence > presence_sessions.sequence`,
		event.ConnToken[:], authenticatedUser, int64(event.Realm), event.ConnectedAt,
		event.OccurredAt, int64(event.Sequence), leaseExpiresAt, online, int64(event.Reason),
	)
	if err != nil {
		return fmt.Errorf("apply presence: %w", err)
	}
	return nil
}

func (s *Store) GroupPresence(ctx context.Context, requester User, groupID uint64) ([]Presence, error) {
	if err := s.requireMember(ctx, requester.ID, groupID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT u.id, u.username, COUNT(p.conn_token)
		FROM group_members gm
		JOIN users u ON u.id = gm.user_id
		LEFT JOIN presence_sessions p ON p.user_id = u.id AND p.online = 1 AND p.lease_expires_at > ?
		WHERE gm.group_id = ?
		GROUP BY u.id, u.username
		ORDER BY u.id`, time.Now().Unix(), int64(groupID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make([]Presence, 0)
	for rows.Next() {
		var value Presence
		var userID int64
		if err := rows.Scan(&userID, &value.User.Username, &value.OnlineSessions); err != nil {
			return nil, err
		}
		value.User.ID = uint64(userID)
		value.Online = value.OnlineSessions > 0
		values = append(values, value)
	}
	return values, rows.Err()
}

func (s *Store) CreateGroup(ctx context.Context, owner User, name, inviteCode string) (Group, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Group{}, err
	}
	defer tx.Rollback()
	now := time.Now().Unix()
	result, err := tx.ExecContext(ctx,
		`INSERT INTO chat_groups(name, invite_code, owner_user_id, created_at) VALUES(?, ?, ?, ?)`,
		name, inviteCode, int64(owner.ID), now,
	)
	if err != nil {
		return Group{}, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return Group{}, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO group_members(group_id, user_id, joined_at) VALUES(?, ?, ?)`, id, int64(owner.ID), now,
	); err != nil {
		return Group{}, err
	}
	if err := tx.Commit(); err != nil {
		return Group{}, err
	}
	return Group{ID: uint64(id), Name: name, InviteCode: inviteCode, OwnerID: owner.ID, JoinedAt: unixString(now)}, nil
}

func (s *Store) JoinGroup(ctx context.Context, user User, inviteCode string) (Group, error) {
	var group Group
	var id, ownerID int64
	err := s.db.QueryRowContext(ctx,
		`SELECT id, name, invite_code, owner_user_id FROM chat_groups WHERE invite_code = ?`, inviteCode,
	).Scan(&id, &group.Name, &group.InviteCode, &ownerID)
	if errors.Is(err, sql.ErrNoRows) {
		return Group{}, ErrGroupNotFound
	}
	if err != nil {
		return Group{}, err
	}
	now := time.Now().Unix()
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO group_members(group_id, user_id, joined_at) VALUES(?, ?, ?)
		 ON CONFLICT(group_id, user_id) DO NOTHING`, id, int64(user.ID), now,
	); err != nil {
		return Group{}, err
	}
	group.ID = uint64(id)
	group.OwnerID = uint64(ownerID)
	group.JoinedAt = unixString(now)
	return group, nil
}

func (s *Store) ListGroups(ctx context.Context, user User) ([]Group, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT g.id, g.name, g.invite_code, g.owner_user_id, m.joined_at
		FROM group_members m JOIN chat_groups g ON g.id = m.group_id
		WHERE m.user_id = ? ORDER BY g.id`, int64(user.ID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := make([]Group, 0)
	for rows.Next() {
		var group Group
		var id, ownerID, joinedAt int64
		if err := rows.Scan(&id, &group.Name, &group.InviteCode, &ownerID, &joinedAt); err != nil {
			return nil, err
		}
		group.ID, group.OwnerID, group.JoinedAt = uint64(id), uint64(ownerID), unixString(joinedAt)
		groups = append(groups, group)
	}
	return groups, rows.Err()
}

func (s *Store) History(ctx context.Context, user User, groupID uint64, limit int) ([]Message, error) {
	if err := s.requireMember(ctx, user.ID, groupID); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT m.id, m.group_id, m.body, m.created_at, u.id, u.username
		FROM messages m JOIN users u ON u.id = m.sender_user_id
		WHERE m.group_id = ? ORDER BY m.id DESC LIMIT ?`, int64(groupID), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	messages := make([]Message, 0)
	for rows.Next() {
		var message Message
		var id, storedGroupID, senderID, createdAt int64
		if err := rows.Scan(&id, &storedGroupID, &message.Text, &createdAt, &senderID, &message.Sender.Username); err != nil {
			return nil, err
		}
		message.ID, message.GroupID, message.Sender.ID = uint64(id), uint64(storedGroupID), uint64(senderID)
		message.CreatedAt = unixString(createdAt)
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for left, right := 0, len(messages)-1; left < right; left, right = left+1, right-1 {
		messages[left], messages[right] = messages[right], messages[left]
	}
	return messages, nil
}

func (s *Store) SaveMessage(ctx context.Context, sender User, groupID uint64, text string) (Message, []uint64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Message{}, nil, err
	}
	defer tx.Rollback()
	var member int
	if err := tx.QueryRowContext(ctx,
		`SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?`, int64(groupID), int64(sender.ID),
	).Scan(&member); errors.Is(err, sql.ErrNoRows) {
		return Message{}, nil, ErrNotMember
	} else if err != nil {
		return Message{}, nil, err
	}
	now := time.Now().Unix()
	result, err := tx.ExecContext(ctx,
		`INSERT INTO messages(group_id, sender_user_id, body, created_at) VALUES(?, ?, ?, ?)`,
		int64(groupID), int64(sender.ID), text, now,
	)
	if err != nil {
		return Message{}, nil, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return Message{}, nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT user_id FROM group_members WHERE group_id = ? ORDER BY user_id`, int64(groupID))
	if err != nil {
		return Message{}, nil, err
	}
	var targets []uint64
	for rows.Next() {
		var target int64
		if err := rows.Scan(&target); err != nil {
			rows.Close()
			return Message{}, nil, err
		}
		targets = append(targets, uint64(target))
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return Message{}, nil, fmt.Errorf("read group members: %w", err)
	}
	if err := rows.Close(); err != nil {
		return Message{}, nil, err
	}
	if err := tx.Commit(); err != nil {
		return Message{}, nil, err
	}
	return Message{
		ID: uint64(id), GroupID: groupID, Sender: sender, Text: text, CreatedAt: unixString(now),
	}, targets, nil
}

func (s *Store) GroupTargets(ctx context.Context, sender User, groupID uint64) ([]uint64, error) {
	if err := s.requireMember(ctx, sender.ID, groupID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT user_id FROM group_members WHERE group_id = ? ORDER BY user_id`, int64(groupID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	values := make([]uint64, 0)
	for rows.Next() {
		var value int64
		if err := rows.Scan(&value); err != nil {
			return nil, err
		}
		values = append(values, uint64(value))
	}
	return values, rows.Err()
}

func (s *Store) requireMember(ctx context.Context, userID, groupID uint64) error {
	var member int
	err := s.db.QueryRowContext(ctx,
		`SELECT 1 FROM group_members WHERE group_id = ? AND user_id = ?`, int64(groupID), int64(userID),
	).Scan(&member)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotMember
	}
	return err
}

func unixString(seconds int64) string {
	return time.Unix(seconds, 0).UTC().Format(time.RFC3339)
}
