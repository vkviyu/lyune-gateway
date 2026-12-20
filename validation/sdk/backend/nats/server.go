package natsbackend

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Serve connects a replica, subscribes to the configured routes and blocks
// until ctx is canceled. Initial connection errors are returned to the caller.
// On a later disconnect it cancels live handlers and installs new subscriptions
// under a fresh private subject. No request or response is replayed.
func Serve(ctx context.Context, cfg Config, handle backend.Handler) error {
	if handle == nil {
		return errors.New("missing backend handler")
	}
	if err := cfg.defaults(); err != nil {
		return err
	}
	for first := true; ctx.Err() == nil; first = false {
		if !first {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(cfg.ReconnectWait):
			}
		}
		s, err := connectSession(ctx, cfg, handle)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if first {
				return err
			}
			continue
		}
		err = s.run()
		if ctx.Err() != nil {
			return nil
		}
		if !errors.Is(err, nats.ErrConnectionClosed) {
			return err
		}
	}
	return nil
}

// One connection generation owns its private inbox, handlers and reports.
// Reconnection always constructs a fresh server.
type server struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	nc     *nats.Conn
	cfg    Config
	handle backend.Handler
	inbox  string

	mu             sync.Mutex
	closing        bool
	streams        map[string]*stream
	reports        map[string]deliveryReport
	pending, bytes int
	handlers       sync.WaitGroup
}

func connectSession(parent context.Context, cfg Config, handle backend.Handler) (*server, error) {
	ctx, cancel := context.WithCancelCause(parent)
	options := append([]nats.Option{nats.Name("lyune-reactor")}, cfg.Options...)
	// Apply our lifecycle policy last. Letting the library reconnect could
	// publish buffered data to a different generation.
	options = append(options, nats.NoReconnect(), nats.RetryOnFailedConnect(false), nats.ReconnectBufSize(0),
		nats.ClosedHandler(func(*nats.Conn) { cancel(nats.ErrConnectionClosed) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			// Losing even a single chunk invalidates the entire session.
			if errors.Is(err, nats.ErrSlowConsumer) {
				err = nats.ErrConnectionClosed
			}
			cancel(err)
		}))
	nc, err := nats.Connect(cfg.URL, options...)
	if err != nil {
		cancel(err)
		return nil, err
	}
	s := &server{
		ctx: ctx, cancel: cancel, nc: nc, cfg: cfg, handle: handle,
		inbox:   cfg.SubjectPrefix + ".in." + token() + ".",
		streams: make(map[string]*stream),
		reports: make(map[string]deliveryReport),
	}
	if err := s.subscribe(); err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

func (s *server) run() error {
	defer s.close()
	if s.cfg.Ready != nil {
		s.cfg.Ready()
	}
	<-s.ctx.Done()
	return context.Cause(s.ctx)
}

func (s *server) close() {
	// Admission and Add hold the same mutex. No handler can join after Wait starts.
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.cancel(nil)
	s.nc.Close()
	s.handlers.Wait()
}

func (s *server) subscribe() error {
	cfg := s.cfg
	// Install the private inbox first. DATA may arrive immediately after binding.
	sub, err := s.nc.Subscribe(s.inbox+"*", s.continueStream)
	if err != nil {
		return err
	}
	if err := sub.SetPendingLimits(cfg.MaxPendingMessages, cfg.MaxPendingBytes); err != nil {
		return err
	}
	for _, r := range cfg.Routes {
		sub, err := s.nc.QueueSubscribe(r.subject(cfg.SubjectPrefix), cfg.Queue, func(msg *nats.Msg) { s.open(r, msg) })
		if err != nil {
			return fmt.Errorf("subscribe %+v: %w", r, err)
		}
		if err := sub.SetPendingLimits(cfg.MaxPendingMessages, cfg.MaxPendingBytes); err != nil {
			return err
		}
	}
	if err := s.nc.FlushTimeout(3 * time.Second); err != nil {
		return err
	}
	return context.Cause(s.ctx)
}

func (s *server) open(route Route, m *nats.Msg) {
	addr, ok := parseGatewayAddress(s.cfg.SubjectPrefix, m.Reply)
	if !ok {
		return
	}
	first, err := protocol.UnmarshalFrame(m.Data)
	if err != nil || !route.accepts(first) {
		_ = s.nc.Publish(m.Reply+".reset", nil)
		return
	}
	x := s.admit(route, m.Reply, first.Header.Flags.IsEOF())
	if x == nil {
		_ = s.nc.Publish(m.Reply+".reset", nil)
		return
	}
	go x.serve(addr, first)
}

// The private inbox carries upload continuations, cancellation and delivery
// reports. The subscription dispatcher never waits for application code.
func (s *server) continueStream(m *nats.Msg) {
	s.mu.Lock()
	x, report := s.streams[m.Subject], s.reports[m.Subject]
	s.mu.Unlock()
	switch {
	case x != nil:
		x.receive(m.Reply, m.Data)
	case report != nil && m.Reply == "":
		report.deliver(m.Data)
	}
}
