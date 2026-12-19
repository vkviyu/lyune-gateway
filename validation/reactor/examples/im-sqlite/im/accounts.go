package im

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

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
