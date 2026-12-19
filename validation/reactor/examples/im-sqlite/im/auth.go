package im

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log"
	"regexp"
	"strings"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/reactor"
	"golang.org/x/crypto/argon2"
)

var usernamePattern = regexp.MustCompile(`^[A-Za-z0-9_]{3,24}$`)

type authRequest struct {
	Action   string `json:"action"`
	Username string `json:"username"`
	Password string `json:"password"`
}

func (s *Service) handleAuth(ctx context.Context, auth reactor.AuthRequest) (reactor.AuthGrant, error) {
	var request authRequest
	if err := json.Unmarshal(auth.Credentials, &request); err != nil {
		return reactor.AuthGrant{}, reactor.Deny("invalid authentication request")
	}
	username := strings.TrimSpace(request.Username)
	usernameKey := strings.ToLower(username)
	if !usernamePattern.MatchString(username) || len(request.Password) < 8 || len(request.Password) > 128 {
		return reactor.AuthGrant{}, reactor.Deny("username or password does not meet the policy")
	}

	var user User
	switch request.Action {
	case "register":
		hash, salt, err := hashPassword(request.Password)
		if err != nil {
			return reactor.AuthGrant{}, err
		}
		user, err = s.store.Register(ctx, username, usernameKey, hash, salt)
		if errors.Is(err, ErrUsernameTaken) {
			return reactor.AuthGrant{}, reactor.Deny("username is already registered")
		}
		if err != nil {
			return reactor.AuthGrant{}, err
		}
	case "login":
		credential, err := s.store.Credential(ctx, usernameKey)
		if errors.Is(err, ErrInvalidLogin) {
			return reactor.AuthGrant{}, reactor.Deny("invalid username or password")
		}
		if err != nil {
			return reactor.AuthGrant{}, err
		}
		if !verifyPassword(request.Password, credential.PasswordSalt, credential.PasswordHash) {
			return reactor.AuthGrant{}, reactor.Deny("invalid username or password")
		}
		user = credential.User
	default:
		return reactor.AuthGrant{}, reactor.Deny("authentication action must be login or register")
	}

	token, tokenHash, err := newToken(32)
	if err != nil {
		return reactor.AuthGrant{}, err
	}
	expiresAt := time.Now().Add(SessionDuration)
	if err := s.store.SaveSession(ctx, tokenHash, user.ID, auth.Realm, auth.ConnToken, expiresAt); err != nil {
		return reactor.AuthGrant{}, err
	}
	opaqueResponse, err := json.Marshal(response{
		OK: true, Type: "authenticated", Token: token,
		ExpiresAt: expiresAt.UTC().Format(time.RFC3339), User: &user,
	})
	if err != nil {
		return reactor.AuthGrant{}, err
	}
	log.Printf("auth success action=%s user_id=%d username=%q realm=%d conn_token=%s", request.Action, user.ID, user.Username, auth.Realm, auth.ConnToken)
	return reactor.AuthGrant{DestID: user.ID, TTLSeconds: AdmissionSeconds, Opaque: opaqueResponse}, nil
}

func (s *Service) authenticateCommand(ctx context.Context, token string) (User, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(decoded) != 32 {
		return User{}, ErrInvalidSession
	}
	digest := sha256.Sum256(decoded)
	return s.store.UserBySession(ctx, digest[:])
}

func hashPassword(password string) ([]byte, []byte, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return nil, nil, err
	}
	return passwordHash(password, salt), salt, nil
}

func passwordHash(password string, salt []byte) []byte {
	return argon2.IDKey([]byte(password), salt, 2, 32*1024, 1, 32)
}

func verifyPassword(password string, salt, expected []byte) bool {
	if len(salt) != 16 || len(expected) != 32 {
		return false
	}
	actual := passwordHash(password, salt)
	return subtle.ConstantTimeCompare(actual, expected) == 1
}

func newToken(size int) (string, []byte, error) {
	raw := make([]byte, size)
	if _, err := rand.Read(raw); err != nil {
		return "", nil, err
	}
	digest := sha256.Sum256(raw)
	return base64.RawURLEncoding.EncodeToString(raw), digest[:], nil
}
