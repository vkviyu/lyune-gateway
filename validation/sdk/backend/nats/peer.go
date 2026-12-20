package natsbackend

import (
	"context"
	"errors"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func (s *server) peer(base string) *backend.Peer {
	// Keep the route capability out of application logs.
	return backend.NewPeer(base[:len(base)-33], func(ctx context.Context, frames []*protocol.Frame) (*protocol.Frame, error) {
		if err := context.Cause(s.ctx); err != nil {
			return nil, err
		}
		id := token()
		subject := base + ".p." + id
		var reply string
		var report chan *protocol.Frame
		if frames[0].Header.Flags&protocol.FlagReport != 0 {
			reply = s.inbox + id
			report = make(chan *protocol.Frame, 1)
			s.mu.Lock()
			if len(s.reports) >= s.cfg.MaxInFlight {
				s.mu.Unlock()
				return nil, errors.New("too many pending delivery reports")
			}
			s.reports[reply] = report
			s.mu.Unlock()
			defer func() {
				s.mu.Lock()
				delete(s.reports, reply)
				s.mu.Unlock()
			}()
		}
		for i, f := range frames {
			data, err := protocol.MarshalFrame(f)
			if err == nil {
				err = ctx.Err()
			}
			if err == nil {
				if i == 0 && report != nil {
					err = s.nc.PublishRequest(subject, reply, data)
				} else {
					err = s.nc.Publish(subject, data)
				}
			}
			if err != nil {
				if i > 0 {
					_ = s.nc.Publish(subject, nil)
				}
				return nil, err
			}
		}
		if report == nil {
			return nil, nil
		}
		select {
		case f := <-report:
			if f == nil {
				return nil, errors.New("invalid delivery report")
			}
			return f, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.ctx.Done():
			return nil, context.Cause(s.ctx)
		case <-time.After(s.cfg.IdleTimeout):
			return nil, context.DeadlineExceeded
		}
	})
}
