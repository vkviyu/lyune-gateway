package im

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"

	"golang.org/x/crypto/argon2"

	"github.com/vkviyu/lyune-gateway/validation/reactor"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	IMGroup          = 1
	IMRoute          = 2
	AdmissionSeconds = 3600
	SessionDuration  = 24 * time.Hour
)

var usernamePattern = regexp.MustCompile(`^[A-Za-z0-9_]{3,24}$`)

type Service struct {
	store         *Store
	echoDelay     time.Duration
	presenceLease time.Duration
}

type authRequest struct {
	Action   string `json:"action"`
	Username string `json:"username"`
	Password string `json:"password"`
}

type commandRequest struct {
	Type       string `json:"type"`
	Token      string `json:"token"`
	Name       string `json:"name,omitempty"`
	InviteCode string `json:"invite_code,omitempty"`
	GroupID    uint64 `json:"group_id,omitempty"`
	Text       string `json:"text,omitempty"`
}

type response struct {
	OK        bool       `json:"ok"`
	Type      string     `json:"type"`
	Error     string     `json:"error,omitempty"`
	Token     string     `json:"token,omitempty"`
	ExpiresAt string     `json:"expires_at,omitempty"`
	User      *User      `json:"user,omitempty"`
	Group     *Group     `json:"group,omitempty"`
	Groups    []Group    `json:"groups,omitempty"`
	Message   *Message   `json:"message,omitempty"`
	Messages  []Message  `json:"messages,omitempty"`
	Presence  []Presence `json:"presence,omitempty"`
	GroupID   uint64     `json:"group_id,omitempty"`
}

func NewService(store *Store, echoDelay, presenceLease time.Duration) *Service {
	return &Service{store: store, echoDelay: echoDelay, presenceLease: presenceLease}
}

func (s *Service) Register(app *reactor.App) {
	app.HandleAuth(s.handleAuth)
	app.HandleLifecycle(s.handleLifecycle)
	app.HandleService(IMGroup, IMRoute, s.handleCommand)
	app.HandleFallback(s.echo)
}

// Echo each fragment so transport validation can observe either half independently.
func (s *Service) echo(ctx context.Context, x *backend.Exchange) error {
	frame := x.Open
	for {
		if s.echoDelay > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(s.echoDelay):
			}
		}
		final := frame.Header.Flags.IsEOF()
		if x.Open.Header.Response == protocol.ResponseRequired {
			if err := x.Respond(fmt.Appendf(nil, "echo: %s", frame.Body), final); err != nil {
				return err
			}
		}
		if final {
			return nil
		}
		next, err := x.ReadData()
		if err != nil {
			return err
		}
		frame = next
	}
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

func (s *Service) handleCommand(ctx context.Context, call reactor.Request) ([]byte, error) {
	var request commandRequest
	if err := json.Unmarshal(call.Body, &request); err != nil {
		return commandFailure("invalid command JSON")
	}
	if request.Type == "typing" {
		if call.Response != protocol.ResponseNone {
			return commandFailure("typing must use a no-response exchange")
		}
	} else if call.Response != protocol.ResponseRequired {
		return commandFailure("this command requires an application response")
	}
	user, err := s.authenticateCommand(ctx, request.Token)
	if err != nil {
		return commandFailure("session is invalid or expired")
	}

	switch request.Type {
	case "typing":
		targets, err := s.store.GroupTargets(ctx, user, request.GroupID)
		if errors.Is(err, ErrNotMember) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		payload, err := json.Marshal(response{OK: true, Type: "typing", User: &user, GroupID: request.GroupID})
		if err != nil {
			return nil, err
		}
		pushCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = call.Peer.Push(pushCtx, targets, payload)
		cancel()
		if err != nil {
			log.Printf("typing push dropped group_id=%d sender=%d: %v", request.GroupID, user.ID, err)
		}
		return nil, nil
	case "list_groups":
		groups, err := s.store.ListGroups(ctx, user)
		if err != nil {
			return nil, err
		}
		return json.Marshal(response{OK: true, Type: "groups", User: &user, Groups: groups})
	case "create_group":
		name := strings.TrimSpace(request.Name)
		if len([]rune(name)) < 2 || len([]rune(name)) > 40 {
			return commandFailure("group name must contain 2-40 characters")
		}
		inviteCode, _, err := newToken(9)
		if err != nil {
			return nil, err
		}
		group, err := s.store.CreateGroup(ctx, user, name, inviteCode)
		if err != nil {
			return nil, err
		}
		return json.Marshal(response{OK: true, Type: "group_created", Group: &group})
	case "join_group":
		inviteCode := strings.TrimSpace(request.InviteCode)
		if inviteCode == "" {
			return commandFailure("invite code is required")
		}
		group, err := s.store.JoinGroup(ctx, user, inviteCode)
		if errors.Is(err, ErrGroupNotFound) {
			return commandFailure("invite code is invalid")
		}
		if err != nil {
			return nil, err
		}
		return json.Marshal(response{OK: true, Type: "group_joined", Group: &group})
	case "history":
		messages, err := s.store.History(ctx, user, request.GroupID, 100)
		if errors.Is(err, ErrNotMember) {
			return commandFailure("not authorized for this group")
		}
		if err != nil {
			return nil, err
		}
		return json.Marshal(response{OK: true, Type: "history", Messages: messages})
	case "presence":
		presence, err := s.store.GroupPresence(ctx, user, request.GroupID)
		if errors.Is(err, ErrNotMember) {
			return commandFailure("not authorized for this group")
		}
		if err != nil {
			return nil, err
		}
		return json.Marshal(response{OK: true, Type: "presence", Presence: presence})
	case "send_message":
		text := strings.TrimSpace(request.Text)
		if text == "" || len([]byte(text)) > 2000 {
			return commandFailure("message must contain 1-2000 bytes")
		}
		message, targets, err := s.store.SaveMessage(ctx, user, request.GroupID, text)
		if errors.Is(err, ErrNotMember) {
			return commandFailure("not authorized for this group")
		}
		if err != nil {
			return nil, err
		}
		pushPayload, err := json.Marshal(response{OK: true, Type: "message", Message: &message})
		if err != nil {
			return nil, err
		}
		pushCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = call.Peer.Push(pushCtx, targets, pushPayload)
		cancel()
		if err != nil {
			// The message is already durable. Offline/reconnecting clients recover it
			// through history; a transient push failure must not undo the send.
			log.Printf("message push deferred to history group_id=%d message_id=%d: %v", message.GroupID, message.ID, err)
		}
		log.Printf("message stored group_id=%d message_id=%d sender=%d targets=%d", message.GroupID, message.ID, user.ID, len(targets))
		return json.Marshal(response{OK: true, Type: "message_sent", Message: &message})
	default:
		return commandFailure("unknown command type")
	}
}

func (s *Service) handleLifecycle(ctx context.Context, event protocol.SessionLifecycle, online bool) error {
	if err := s.store.ApplyPresence(ctx, event, online, s.presenceLease); err != nil {
		return err
	}
	log.Printf("presence online=%t realm=%d dest_id=%d conn_token=%s reason=%d", online, event.Realm, event.DestID, event.ConnToken, event.Reason)
	return nil
}

func (s *Service) authenticateCommand(ctx context.Context, token string) (User, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(decoded) != 32 {
		return User{}, ErrInvalidSession
	}
	digest := sha256.Sum256(decoded)
	return s.store.UserBySession(ctx, digest[:])
}

func commandFailure(reason string) ([]byte, error) {
	return json.Marshal(response{OK: false, Type: "error", Error: reason})
}

func hashPassword(password string) ([]byte, []byte, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return nil, nil, err
	}
	return argon2.IDKey([]byte(password), salt, 2, 32*1024, 1, 32), salt, nil
}

func verifyPassword(password string, salt, expected []byte) bool {
	if len(salt) != 16 || len(expected) != 32 {
		return false
	}
	actual := argon2.IDKey([]byte(password), salt, 2, 32*1024, 1, 32)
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
