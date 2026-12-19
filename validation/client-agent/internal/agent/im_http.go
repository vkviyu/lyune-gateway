package agent

import (
	"net/http"
	"strconv"
	"time"
)

// Only the HTTP adapter understands session IDs and browser polling.
func (s *Server) requireIMSession(w http.ResponseWriter, id string) *imAppSession {
	session, err := s.imSession(id)
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return nil
	}
	return session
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
	appSession := s.requireIMSession(w, r.URL.Query().Get("session_id"))
	if appSession == nil {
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
	appSession := s.requireIMSession(w, request.SessionID)
	if appSession == nil {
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
	appSession := s.requireIMSession(w, request.SessionID)
	if appSession == nil {
		return
	}
	writeExchangeResponse(w, RunExchanges(r.Context(), appSession.cli.Conn(), request.ExchangeRequest))
}

func (s *Server) handleIMEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	appSession := s.requireIMSession(w, r.URL.Query().Get("session_id"))
	if appSession == nil {
		return
	}
	after, _ := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)
	timeoutMS, _ := strconv.Atoi(r.URL.Query().Get("timeout_ms"))
	if timeoutMS <= 0 || timeoutMS > 30_000 {
		timeoutMS = 25_000
	}
	events := appSession.events.wait(r.Context(), appSession.cli.Closed(), after, time.Duration(timeoutMS)*time.Millisecond)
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
	appSession := s.requireIMSession(w, request.SessionID)
	if appSession == nil {
		return
	}
	appSession.writeOnNextPush.Store(true)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "armed": true})
}
