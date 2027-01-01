package agent

import (
	"cmp"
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
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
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
	mux.HandleFunc("/api/status", requireMethod(http.MethodGet, s.handleStatus))
	mux.HandleFunc("/api/connect", postJSON(s.handleConnect))
	mux.HandleFunc("/api/disconnect", requireMethod(http.MethodPost, s.handleDisconnect))
	mux.HandleFunc("/api/exchange", postJSON(s.handleExchange))
	mux.HandleFunc("/api/im/auth", postJSON(s.handleIMAuth))
	mux.HandleFunc("/api/im/status", requireMethod(http.MethodGet, s.handleIMStatus))
	mux.HandleFunc("/api/im/command", postJSON(s.handleIMCommand))
	mux.HandleFunc("/api/im/exchange", postJSON(s.handleIMExchange))
	mux.HandleFunc("/api/im/events", requireMethod(http.MethodGet, s.handleIMEvents))
	mux.HandleFunc("/api/im/logout", postJSON(s.handleIMLogout))
	mux.HandleFunc("/api/im/violate-server-stream", postJSON(s.handleIMViolateServerStream))
	mux.HandleFunc("/api/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "alpn": protocol.ALPN})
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
	s.mu.RLock()
	defer s.mu.RUnlock()
	writeJSON(w, http.StatusOK, s.statusLocked())
}

func (s *Server) dialConfig(address, serverName string, insecure bool) client.DialConfig {
	return client.DialConfig{
		Address:            cmp.Or(address, s.config.GatewayAddress),
		ServerName:         cmp.Or(serverName, s.config.ServerName),
		InsecureSkipVerify: insecure || s.config.InsecureSkipVerify,
	}
}

func (s *Server) handleConnect(w http.ResponseWriter, r *http.Request, request connectRequest) {
	cfg := s.dialConfig(request.Address, request.ServerName, request.InsecureSkipVerify)
	cli, err := client.Dial(r.Context(), cfg, client.Options{})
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

	log.Printf("connected target=%s local=%s alpn=%s", cfg.Address, cli.Conn().LocalAddr(), status.ALPN)
	writeJSON(w, http.StatusOK, status)
}

func (s *Server) handleDisconnect(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.diagnostic != nil {
		s.diagnostic.Close("validation UI disconnect")
	}
	s.diagnostic = nil
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, statusResponse{Connected: false})
}

func (s *Server) handleExchange(w http.ResponseWriter, r *http.Request, request ExchangeRequest) {
	s.serveExchange(w, r, request, nil)
}

// A non-nil ID always selects IM, including a missing or empty session_id.
func (s *Server) serveExchange(w http.ResponseWriter, r *http.Request, request ExchangeRequest, imSessionID *string) {
	if err := PrepareExchangeRequest(&request); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	var conn *quic.Conn
	if imSessionID != nil {
		appSession := s.requireIMSession(w, *imSessionID)
		if appSession == nil {
			return
		}
		conn = appSession.cli.Conn()
	} else {
		var err error
		conn, err = s.DiagnosticConn()
		if err != nil {
			writeError(w, http.StatusConflict, err)
			return
		}
	}
	response := RunExchanges(r.Context(), conn, request)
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

// Preserve exact method matching (including HEAD) and the JSON error format.
func requireMethod(method string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method {
			writeError(w, http.StatusMethodNotAllowed, errors.New("method not allowed"))
			return
		}
		next(w, r)
	}
}

func postJSON[T any](next func(http.ResponseWriter, *http.Request, T)) http.HandlerFunc {
	return requireMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		var request *T
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		decoder.DisallowUnknownFields()
		err := decoder.Decode(&request)
		if err == nil && (request == nil || decoder.Decode(&struct{}{}) != io.EOF) {
			err = errors.New("expected a single JSON object of at most 1 MiB")
		}
		_ = r.Body.Close()
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("invalid JSON: %w", err))
			return
		}
		next(w, r, *request)
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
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
