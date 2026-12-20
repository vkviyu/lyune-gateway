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
	started := false
	for ctx.Err() == nil {
		connected, err := serveSession(ctx, cfg, handle)
		if ctx.Err() != nil {
			return nil
		}
		started = started || connected
		if !started || (err != nil && !errors.Is(err, nats.ErrConnectionClosed) && connected) {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(cfg.ReconnectWait):
		}
	}
	return nil
}

type server struct {
	ctx    context.Context
	nc     *nats.Conn
	cfg    Config
	handle backend.Handler
	inbox  string

	mu             sync.Mutex
	closing        bool
	streams        map[string]*stream
	reports        map[string]chan *protocol.Frame
	pending, bytes int
	handlers       sync.WaitGroup
}

func serveSession(parent context.Context, cfg Config, handle backend.Handler) (bool, error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	options := append([]nats.Option{nats.Name("lyune-reactor")}, cfg.Options...)
	// A reconnect buffer could publish stale data to another generation.
	options = append(options, nats.NoReconnect(), nats.RetryOnFailedConnect(false), nats.ReconnectBufSize(0),
		nats.ClosedHandler(func(*nats.Conn) { cancel(nats.ErrConnectionClosed) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			// Never continue a stream after losing chunks to a slow consumer.
			if errors.Is(err, nats.ErrSlowConsumer) {
				cancel(nats.ErrConnectionClosed)
				return
			}
			cancel(err)
		}))
	nc, err := nats.Connect(cfg.URL, options...)
	if err != nil {
		return false, err
	}
	s := &server{ctx: ctx, nc: nc, cfg: cfg, handle: handle,
		inbox:   cfg.SubjectPrefix + ".in." + token() + ".",
		streams: make(map[string]*stream), reports: make(map[string]chan *protocol.Frame)}
	defer func() {
		s.mu.Lock()
		s.closing = true
		s.mu.Unlock()
		cancel(nil)
		nc.Close()
		s.handlers.Wait()
	}()
	if err := s.subscribe(); err != nil {
		return false, err
	}
	if err := nc.FlushTimeout(3 * time.Second); err != nil {
		return false, err
	}
	if ctx.Err() != nil {
		return false, context.Cause(ctx)
	}
	if cfg.Ready != nil {
		cfg.Ready()
	}
	<-ctx.Done()
	return true, context.Cause(ctx)
}

func (s *server) subscribe() error {
	cfg := s.cfg
	// Register the private inbox first. A frame published immediately after
	// the binding must always have a live subscriber on the selected replica.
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
	return nil
}

func (s *server) open(route Route, m *nats.Msg) {
	base, ok := gatewayBase(s.cfg.SubjectPrefix, m.Reply)
	if !ok {
		return
	}
	first, err := protocol.UnmarshalFrame(m.Data)
	if err != nil || !route.accepts(first) {
		_ = s.nc.Publish(m.Reply+".reset", nil)
		return
	}

	s.mu.Lock()
	if s.closing || len(s.streams) >= s.cfg.MaxInFlight {
		s.mu.Unlock()
		_ = s.nc.Publish(m.Reply+".reset", nil)
		return
	}
	ctx, cancel := context.WithCancelCause(context.WithValue(s.ctx, routeKey{}, route))
	x := &stream{server: s, ctx: ctx, cancel: cancel, reply: m.Reply, target: s.inbox + token(), receivedEOF: first.Header.Flags.IsEOF()}
	if !x.receivedEOF {
		x.input = make(chan *protocol.Frame, s.cfg.MaxBufferedFrames)
	}
	x.timer = time.AfterFunc(s.cfg.IdleTimeout, func() { x.abort(context.DeadlineExceeded) })
	s.streams[x.target] = x
	s.handlers.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.handlers.Done()
		defer x.finish()
		if !first.Header.Flags.IsEOF() || first.Header.Response == protocol.ResponseRequired {
			if err := s.nc.PublishRequest(x.reply, x.target, nil); err != nil {
				return
			}
		}
		backend.ServeExchange(ctx, s.peer(base), first, x, s.handle)
	}()
}

func (s *server) continueStream(m *nats.Msg) {
	s.mu.Lock()
	x, report := s.streams[m.Subject], s.reports[m.Subject]
	s.mu.Unlock()
	if x == nil {
		if report != nil && m.Reply == "" {
			f, err := protocol.UnmarshalFrame(m.Data)
			if err != nil || f.Header.Type != protocol.FrameData || !f.Header.Flags.IsEOF() {
				f = nil
			}
			select {
			case report <- f:
			default:
			}
		}
		return
	}
	if len(m.Data) == 0 && m.Reply == "" {
		x.cancel(context.Canceled)
		return
	}
	if m.Reply != x.reply {
		return
	}
	if len(m.Data) == 0 {
		if !x.enqueue(nil) {
			x.abort(errors.New("invalid or over-limit FIN"))
		}
		return
	}
	f, err := protocol.UnmarshalFrame(m.Data)
	if err != nil || f.Header.Type != protocol.FrameData || !x.enqueue(f) {
		x.abort(errors.New("invalid or over-limit DATA"))
	}
}
