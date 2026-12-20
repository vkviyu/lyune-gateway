// Package natsbackend serves the same backend.Handler as the QUIC adapter over
// Core NATS. Each queue-group subscription selects a replica for an OPEN.
// Upload chunks go directly to that replica until the exchange ends.
package natsbackend

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

// Route is the gateway-selected scope. A control OPEN carries a control code
// instead of the service route key, so the subject is authoritative.
type Route struct {
	Realm    uint16 `json:"realm"`
	Group    uint8  `json:"group"`
	RouteKey uint8  `json:"route_key"`
}

type routeKey struct{}

// RouteFromContext returns the exact subscription that received the OPEN.
func RouteFromContext(ctx context.Context) (Route, bool) {
	r, ok := ctx.Value(routeKey{}).(Route)
	return r, ok
}

// Config defines one replica. Replicas of the same service must join the same
// Queue. Use Options for TLS roots, client certificates or user credentials.
// Serve owns reconnection, error handling and shutdown. Ready, when non-nil,
// runs after the subscription barrier on each new connection.
type Config struct {
	URL                string
	SubjectPrefix      string
	Routes             []Route
	Queue              string
	Options            []nats.Option
	Ready              func()
	MaxInFlight        int
	MaxPendingMessages int
	MaxPendingBytes    int
	MaxBufferedFrames  int
	IdleTimeout        time.Duration
	ReconnectWait      time.Duration
}

func (cfg *Config) defaults() error {
	if cfg.Queue == "" {
		cfg.Queue = "workers"
	}
	if cfg.MaxInFlight == 0 {
		cfg.MaxInFlight = 4096
	}
	if cfg.MaxPendingMessages == 0 {
		cfg.MaxPendingMessages = 1024
	}
	if cfg.MaxPendingBytes == 0 {
		cfg.MaxPendingBytes = 8 << 20
	}
	if cfg.MaxBufferedFrames == 0 {
		cfg.MaxBufferedFrames = 64
	}
	if cfg.IdleTimeout == 0 {
		// The gateway owns the 60 s exchange deadline. Allow it to cancel
		// first and reap orphaned handlers if a cancellation is lost.
		cfg.IdleTimeout = 90 * time.Second
	}
	if cfg.ReconnectWait == 0 {
		cfg.ReconnectWait = time.Second
	}
	if strings.TrimSpace(cfg.URL) == "" || len(cfg.Routes) == 0 || !validPrefix(cfg.SubjectPrefix) || !validPrefix(cfg.Queue) {
		return errors.New("NATS requires URL, subject prefix, queue and explicit routes")
	}
	if cfg.MaxInFlight < 1 || cfg.MaxPendingMessages < 1 || cfg.MaxPendingBytes < 1 ||
		cfg.MaxBufferedFrames < 1 || cfg.IdleTimeout < 0 || cfg.ReconnectWait < 0 {
		return errors.New("invalid NATS limits or timeouts")
	}
	cfg.MaxBufferedFrames = min(cfg.MaxBufferedFrames, cfg.MaxPendingMessages)
	seen := make(map[Route]bool)
	for _, r := range cfg.Routes {
		if seen[r] {
			return fmt.Errorf("duplicate NATS route %+v", r)
		}
		seen[r] = true
	}
	return nil
}

func validPrefix(s string) bool {
	if len(s) == 0 || len(s) > 64 || strings.HasPrefix(s, ".") || strings.HasSuffix(s, ".") || strings.Contains(s, "..") {
		return false
	}
	for _, c := range s {
		if c != '.' && c != '-' && c != '_' && !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z') && !(c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}
