package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	agentconfig "github.com/vkviyu/lyune-gateway/validation/client-agent/internal/config"
	"github.com/vkviyu/lyune-gateway/validation/client-agent/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/client-agent/sdk/wire"
)

type Server struct {
	mu         sync.RWMutex
	diagnostic *client.Client
	config     agentconfig.Config
	imMu       sync.RWMutex
	imSessions map[string]*imAppSession
}

type connectRequest struct {
	Address            string `json:"address"`
	ServerName         string `json:"server_name"`
	InsecureSkipVerify bool   `json:"insecure_skip_verify"`
}

type statusResponse struct {
	Connected          bool   `json:"connected"`
	Target             string `json:"target,omitempty"`
	ServerName         string `json:"server_name,omitempty"`
	ALPN               string `json:"alpn,omitempty"`
	LocalAddress       string `json:"local_address,omitempty"`
	RemoteAddress      string `json:"remote_address,omitempty"`
	ConnectedAt        string `json:"connected_at,omitempty"`
	ConnectionClosedBy string `json:"connection_closed_by,omitempty"`
}

func New(cfg agentconfig.Config) *Server {
	return &Server{config: cfg}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/status", s.handleStatus)
	mux.HandleFunc("/api/connect", s.handleConnect)
	mux.HandleFunc("/api/disconnect", s.handleDisconnect)
	mux.HandleFunc("/api/exchange", s.handleExchange)
	mux.HandleFunc("/api/im/auth", s.handleIMAuth)
	mux.HandleFunc("/api/im/status", s.handleIMStatus)
	mux.HandleFunc("/api/im/command", s.handleIMCommand)
	mux.HandleFunc("/api/im/exchange", s.handleIMExchange)
	mux.HandleFunc("/api/im/events", s.handleIMEvents)
	mux.HandleFunc("/api/im/logout", s.handleIMLogout)
	mux.HandleFunc("/api/im/violate-server-stream", s.handleIMViolateServerStream)
	mux.HandleFunc("/api/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "alpn": wire.ALPN})
	})
	return localCORS(mux, s.config.AllowedOrigins)
}

func (s *Server) DiagnosticConn() (*quic.Conn, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.diagnostic == nil {
		return nil, errors.New("not connected; call /api/connect first")
	}
	return s.diagnostic.ActiveConn()
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w)
		return
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	writeJSON(w, http.StatusOK, s.statusLocked())
}

func (s *Server) handleConnect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var request connectRequest
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if request.Address == "" {
		request.Address = s.config.GatewayAddress
	}
	if request.ServerName == "" {
		request.ServerName = s.config.ServerName
	}
	if !request.InsecureSkipVerify {
		request.InsecureSkipVerify = s.config.InsecureSkipVerify
	}

	cli, err := client.Dial(r.Context(), client.DialConfig{
		Address:            request.Address,
		ServerName:         request.ServerName,
		InsecureSkipVerify: request.InsecureSkipVerify,
	}, client.Options{})
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}

	s.mu.Lock()
	if s.diagnostic != nil {
		s.diagnostic.Close("replaced by validation UI")
	}
	s.diagnostic = cli
	status := s.statusLocked()
	s.mu.Unlock()

	log.Printf("connected target=%s local=%s alpn=%s", request.Address, cli.Conn().LocalAddr(), status.ALPN)
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handleDisconnect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	s.mu.Lock()
	if s.diagnostic != nil {
		s.diagnostic.Close("validation UI disconnect")
	}
	s.diagnostic = nil
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, statusResponse{Connected: false})
}

func (s *Server) handleExchange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	var request ExchangeRequest
	if err := decodeJSON(r, &request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if err := PrepareExchangeRequest(&request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}

	conn, err := s.DiagnosticConn()
	if err != nil {
		writeError(w, http.StatusConflict, err)
		return
	}
	writeExchangeResponse(w, RunExchanges(r.Context(), conn, request))
}

func writeExchangeResponse(w http.ResponseWriter, response ExchangeResponse) {
	status := http.StatusOK
	if response.Failed > 0 {
		status = http.StatusBadGateway
	}
	writeJSON(w, status, response)
}

func (s *Server) statusLocked() statusResponse {
	if s.diagnostic == nil {
		return statusResponse{Connected: false}
	}
	st := s.diagnostic.Status()
	if !st.Connected {
		return statusResponse{
			Connected:          false,
			Target:             st.Target,
			ServerName:         st.ServerName,
			ConnectionClosedBy: st.ConnectionClosedBy,
		}
	}
	return statusResponse{
		Connected:     true,
		Target:        st.Target,
		ServerName:    st.ServerName,
		ALPN:          st.ALPN,
		LocalAddress:  st.LocalAddress,
		RemoteAddress: st.RemoteAddress,
		ConnectedAt:   st.ConnectedAt.Format(time.RFC3339Nano),
	}
}

func decodeJSON(r *http.Request, target any) error {
	defer r.Body.Close()
	decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func methodNotAllowed(w http.ResponseWriter) {
	writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
}

func localCORS(next http.Handler, allowedOrigins []string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		for _, allowed := range allowedOrigins {
			if origin != allowed {
				continue
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			break
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
