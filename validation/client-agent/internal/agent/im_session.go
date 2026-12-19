package agent

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
)

type imAppSession struct {
	id  string
	cli *client.Client

	mu    sync.RWMutex
	token string
	user  *imUser

	events          eventLog
	writeOnNextPush atomic.Bool
}

func (s *Server) imSessionForAuth(ctx context.Context, request imAuthRequest) (*imAppSession, bool, error) {
	if request.SessionID != "" {
		existing, err := s.imSession(request.SessionID)
		return existing, false, err
	}

	cfg := s.dialConfig(request.Address, request.ServerName, request.Insecure)
	id, err := randomID(18)
	if err != nil {
		return nil, false, err
	}
	cli, err := client.Dial(ctx, cfg, client.Options{})
	if err != nil {
		return nil, false, err
	}
	appSession := &imAppSession{id: id, cli: cli}

	s.imMu.Lock()
	if s.imSessions == nil {
		s.imSessions = make(map[string]*imAppSession)
	}
	s.imSessions[id] = appSession
	s.imMu.Unlock()
	go appSession.acceptServerStreams()
	log.Printf("IM session connected id=%s target=%s local=%s", id, cfg.Address, cli.Conn().LocalAddr())
	return appSession, true, nil
}

func (s *Server) imSession(id string) (*imAppSession, error) {
	if id == "" {
		return nil, errors.New("session_id is required")
	}
	s.imMu.RLock()
	found := s.imSessions[id]
	s.imMu.RUnlock()
	if found == nil {
		return nil, errors.New("IM session not found")
	}
	return found, nil
}

func (s *Server) removeIMSession(id string) {
	s.imMu.Lock()
	delete(s.imSessions, id)
	s.imMu.Unlock()
}

func (s *imAppSession) status() imSessionStatus {
	transportStatus := s.cli.Status()

	s.mu.RLock()
	token := s.token
	user := s.user
	s.mu.RUnlock()

	return imSessionStatus{
		SessionID:          s.id,
		Connected:          transportStatus.Connected,
		Authenticated:      token != "",
		Target:             transportStatus.Target,
		ALPN:               transportStatus.ALPN,
		LocalAddress:       transportStatus.LocalAddress,
		RemoteAddress:      transportStatus.RemoteAddress,
		ConnectedAt:        transportStatus.ConnectedAt.Format(time.RFC3339Nano),
		DestID:             transportStatus.DestID,
		AdmissionTTL:       transportStatus.AdmissionTTL,
		User:               user,
		ConnectionClosedBy: transportStatus.ConnectionClosedBy,
	}
}

func (s *imAppSession) close(reason string) { s.cli.Close(reason) }

func randomID(size int) (string, error) {
	value := make([]byte, size)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(value), nil
}
