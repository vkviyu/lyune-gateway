package agent

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/client-agent/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/client-agent/sdk/wire"
)

const (
	imGroup = 1
	imRoute = 2
)

type imUser struct {
	ID       uint64 `json:"id"`
	Username string `json:"username"`
}

type imEvent struct {
	Seq        uint64          `json:"seq"`
	ReceivedAt string          `json:"received_at"`
	Targets    []uint64        `json:"targets"`
	Payload    json.RawMessage `json:"payload"`
}

type imSessionStatus struct {
	SessionID          string  `json:"session_id"`
	Connected          bool    `json:"connected"`
	Authenticated      bool    `json:"authenticated"`
	Target             string  `json:"target,omitempty"`
	ALPN               string  `json:"alpn,omitempty"`
	LocalAddress       string  `json:"local_address,omitempty"`
	RemoteAddress      string  `json:"remote_address,omitempty"`
	ConnectedAt        string  `json:"connected_at,omitempty"`
	DestID             uint64  `json:"dest_id,omitempty"`
	AdmissionTTL       uint32  `json:"admission_ttl_seconds,omitempty"`
	User               *imUser `json:"user,omitempty"`
	ConnectionClosedBy string  `json:"connection_closed_by,omitempty"`
}

type imAuthRequest struct {
	SessionID  string `json:"session_id,omitempty"`
	Address    string `json:"address,omitempty"`
	ServerName string `json:"server_name,omitempty"`
	Insecure   bool   `json:"insecure_skip_verify"`
	Action     string `json:"action"`
	Username   string `json:"username"`
	Password   string `json:"password"`
}

type imCommandRequest struct {
	SessionID  string `json:"session_id"`
	Type       string `json:"type"`
	Name       string `json:"name,omitempty"`
	InviteCode string `json:"invite_code,omitempty"`
	GroupID    uint64 `json:"group_id,omitempty"`
	Text       string `json:"text,omitempty"`
}

type imAuthPayload struct {
	OK        bool    `json:"ok"`
	Type      string  `json:"type"`
	Token     string  `json:"token"`
	ExpiresAt string  `json:"expires_at"`
	User      *imUser `json:"user"`
}

type imAppSession struct {
	id  string
	cli *client.Client

	mu              sync.RWMutex
	token           string
	user            *imUser
	events          []imEvent
	nextSeq         uint64
	notify          chan struct{}
	closedErr       string
	writeOnNextPush bool
}

func (s *Server) handleIMAuth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var request imAuthRequest
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	appSession, created, err := s.imSessionForAuth(r.Context(), request)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	if err := appSession.authenticate(r.Context(), request.Action, request.Username, request.Password); err != nil {
		if created {
			s.removeIMSession(appSession.id)
			appSession.close("authentication rejected")
		}
		writeError(w, http.StatusUnauthorized, err)
		return
	}
	writeJSON(w, http.StatusOK, appSession.status())
}

func (s *Server) handleIMStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	appSession, err := s.imSession(r.URL.Query().Get("session_id"))
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return
	}
	writeJSON(w, http.StatusOK, appSession.status())
}

func (s *Server) handleIMCommand(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var request imCommandRequest
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	appSession, err := s.imSession(request.SessionID)
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return
	}
	payload, err := appSession.command(r.Context(), request)
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}

func (s *Server) handleIMExchange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var request struct {
		SessionID string `json:"session_id"`
		ExchangeRequest
	}
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := PrepareExchangeRequest(&request.ExchangeRequest); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	appSession, err := s.imSession(request.SessionID)
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return
	}
	writeExchangeResponse(w, RunExchanges(r.Context(), appSession.cli.Conn(), request.ExchangeRequest))
}

func (s *Server) handleIMEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	appSession, err := s.imSession(r.URL.Query().Get("session_id"))
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return
	}
	after, _ := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)
	timeoutMS, _ := strconv.Atoi(r.URL.Query().Get("timeout_ms"))
	if timeoutMS <= 0 || timeoutMS > 30_000 {
		timeoutMS = 25_000
	}
	events := appSession.waitEvents(r.Context(), after, time.Duration(timeoutMS)*time.Millisecond)
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) handleIMLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var request struct {
		SessionID string `json:"session_id"`
	}
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	appSession, err := s.imSession(request.SessionID)
	if err == nil {
		s.removeIMSession(request.SessionID)
		appSession.close("user logged out")
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleIMViolateServerStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var request struct {
		SessionID string `json:"session_id"`
	}
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	appSession, err := s.imSession(request.SessionID)
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return
	}
	appSession.mu.Lock()
	appSession.writeOnNextPush = true
	appSession.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "armed": true})
}

func (s *Server) imSessionForAuth(ctx context.Context, request imAuthRequest) (*imAppSession, bool, error) {
	if request.SessionID != "" {
		existing, err := s.imSession(request.SessionID)
		return existing, false, err
	}
	address := request.Address
	if address == "" {
		address = s.config.GatewayAddress
	}
	serverName := request.ServerName
	if serverName == "" {
		serverName = s.config.ServerName
	}
	if !request.Insecure {
		request.Insecure = s.config.InsecureSkipVerify
	}
	id, err := randomID(18)
	if err != nil {
		return nil, false, err
	}

	cli, err := client.Dial(ctx, client.DialConfig{
		Address:            address,
		ServerName:         serverName,
		InsecureSkipVerify: request.Insecure,
	}, client.Options{})
	if err != nil {
		return nil, false, err
	}
	appSession := &imAppSession{
		id:     id,
		cli:    cli,
		notify: make(chan struct{}),
	}

	s.imMu.Lock()
	if s.imSessions == nil {
		s.imSessions = make(map[string]*imAppSession)
	}
	s.imSessions[id] = appSession
	s.imMu.Unlock()
	go appSession.acceptServerStreams()
	log.Printf("IM session connected id=%s target=%s local=%s", id, address, cli.Conn().LocalAddr())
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

func (s *imAppSession) authenticate(ctx context.Context, action, username, password string) error {
	credentials, err := json.Marshal(map[string]string{
		"action":   action,
		"username": username,
		"password": password,
	})
	if err != nil {
		return err
	}
	grant, err := s.cli.Authenticate(ctx, credentials)
	if err != nil {
		return err
	}
	var payload imAuthPayload
	if err := json.Unmarshal(grant.Opaque, &payload); err != nil || !payload.OK || payload.Token == "" || payload.User == nil {
		return errors.New("authentication service returned an invalid application session")
	}
	s.mu.Lock()
	s.token = payload.Token
	s.user = payload.User
	s.mu.Unlock()
	return nil
}

func (s *imAppSession) command(ctx context.Context, request imCommandRequest) (json.RawMessage, error) {
	s.mu.RLock()
	token := s.token
	s.mu.RUnlock()
	if token == "" {
		return nil, errors.New("session is not authenticated")
	}
	body, err := json.Marshal(map[string]any{
		"type":        request.Type,
		"token":       token,
		"name":        request.Name,
		"invite_code": request.InviteCode,
		"group_id":    request.GroupID,
		"text":        request.Text,
	})
	if err != nil {
		return nil, err
	}
	if request.Type == "typing" {
		if err := s.cli.SendNoResponse(ctx, imGroup, imRoute, body); err != nil {
			var gwErr *client.GatewayError
			if errors.As(err, &gwErr) {
				return nil, fmt.Errorf("gateway rejected no-response exchange: %s", gwErr.Reason)
			}
			return nil, err
		}
		return json.RawMessage(`{"ok":true,"type":"accepted"}`), nil
	}

	responseBody, err := s.cli.Request(ctx, imGroup, imRoute, body)
	if err != nil {
		var gwErr *client.GatewayError
		if errors.As(err, &gwErr) {
			return nil, fmt.Errorf("gateway rejected IM exchange: %s", gwErr.Reason)
		}
		return nil, err
	}
	if !json.Valid(responseBody) {
		return nil, errors.New("IM backend returned invalid JSON")
	}
	return json.RawMessage(responseBody), nil
}

func (s *imAppSession) acceptServerStreams() {
	conn := s.cli.Conn()
	for {
		stream, err := conn.AcceptStream(conn.Context())
		if err != nil {
			s.mu.Lock()
			if s.closedErr == "" {
				s.closedErr = fmt.Sprint(context.Cause(conn.Context()))
			}
			s.signalLocked()
			s.mu.Unlock()
			return
		}
		go s.readServerStream(stream)
	}
}

func (s *imAppSession) readServerStream(stream *quic.Stream) {
	defer stream.Close()
	push, err := client.ReadPeerPush(stream)
	if err != nil {
		if !errors.Is(err, io.EOF) {
			log.Printf("IM session %s read push: %v", s.id, err)
		}
		return
	}

	s.mu.Lock()
	violateDirection := s.writeOnNextPush
	s.writeOnNextPush = false
	s.mu.Unlock()
	if violateDirection {
		invalid, buildErr := wire.NewOpen(wire.DestService, imGroup, imRoute, wire.ResponseRequired, wire.FlagEOF, []byte("client bytes on a Gateway-initiated stream"))
		if buildErr == nil {
			_ = wire.WriteFrame(stream, invalid)
		}
		return
	}

	if !json.Valid(push.Payload) {
		log.Printf("IM session %s rejected malformed push JSON", s.id)
		return
	}
	s.mu.Lock()
	s.nextSeq++
	event := imEvent{
		Seq:        s.nextSeq,
		ReceivedAt: push.ReceivedAt.Format(time.RFC3339Nano),
		Targets:    push.Targets,
		Payload:    append(json.RawMessage(nil), push.Payload...),
	}
	s.events = append(s.events, event)
	if len(s.events) > 512 {
		s.events = append([]imEvent(nil), s.events[len(s.events)-512:]...)
	}
	s.signalLocked()
	s.mu.Unlock()
}

func (s *imAppSession) waitEvents(ctx context.Context, after uint64, timeout time.Duration) []imEvent {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		s.mu.RLock()
		events := s.eventsAfterLocked(after)
		notify := s.notify
		s.mu.RUnlock()
		if len(events) > 0 {
			return events
		}
		select {
		case <-ctx.Done():
			return []imEvent{}
		case <-s.cli.Closed():
			return []imEvent{}
		case <-deadline.C:
			return []imEvent{}
		case <-notify:
		}
	}
}

func (s *imAppSession) eventsAfterLocked(after uint64) []imEvent {
	index := 0
	for index < len(s.events) && s.events[index].Seq <= after {
		index++
	}
	return append([]imEvent(nil), s.events[index:]...)
}

func (s *imAppSession) signalLocked() {
	close(s.notify)
	s.notify = make(chan struct{})
}

func (s *imAppSession) status() imSessionStatus {
	transportStatus := s.cli.Status()

	s.mu.RLock()
	token := s.token
	user := s.user
	closedErr := s.closedErr
	s.mu.RUnlock()

	if closedErr == "" {
		closedErr = transportStatus.ConnectionClosedBy
	}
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
		ConnectionClosedBy: closedErr,
	}
}

func (s *imAppSession) close(reason string) {
	s.cli.Close(reason)
	s.mu.Lock()
	s.closedErr = reason
	s.signalLocked()
	s.mu.Unlock()
}

func randomID(size int) (string, error) {
	value := make([]byte, size)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(value), nil
}
