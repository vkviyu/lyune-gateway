package im

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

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

func unixString(seconds int64) string {
	return time.Unix(seconds, 0).UTC().Format(time.RFC3339)
}
