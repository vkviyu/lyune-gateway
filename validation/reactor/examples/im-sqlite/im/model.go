// Package im is a SQLite-backed application demonstrating the Reactor and Go SDK.
package im

import "errors"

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
