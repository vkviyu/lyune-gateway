package natsbackend

import (
	"context"
	"errors"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func (s *server) peer(addr gatewayAddress) *backend.Peer {
	return backend.NewStreamingPeer(addr.connection, func(ctx context.Context, report bool, produce backend.FrameProducer) (*protocol.Frame, error) {
		return s.push(ctx, addr, report, produce)
	})
}

// Register the optional report before OPEN. The gateway may reply immediately.
func (s *server) push(ctx context.Context, addr gatewayAddress, wantReport bool, produce backend.FrameProducer) (*protocol.Frame, error) {
	if err := context.Cause(s.ctx); err != nil {
		return nil, err
	}
	id := token()
	subject := addr.push(id)
	var reply string
	var report deliveryReport
	if wantReport {
		reply = s.inbox + id
		var err error
		report, err = s.registerReport(reply)
		if err != nil {
			return nil, err
		}
		defer s.removeReport(reply)
	}
	opened := false
	err := produce(func(f *protocol.Frame) error {
		if err := s.publishFrame(ctx, subject, reply, f); err != nil {
			return err
		}
		opened = true
		reply = "" // Only OPEN carries the optional reply subject.
		return nil
	})
	if err != nil {
		if opened {
			// Retire only this incomplete push, without inventing an EOF.
			_ = s.nc.Publish(subject, nil)
		}
		return nil, err
	}
	if report == nil {
		return nil, nil
	}
	return report.wait(ctx, s.ctx, s.cfg.IdleTimeout)
}

func (s *server) publishFrame(ctx context.Context, subject, reply string, f *protocol.Frame) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := context.Cause(s.ctx); err != nil {
		return err
	}
	data, err := protocol.MarshalFrame(f)
	if err != nil {
		return err
	}
	if reply != "" {
		return s.nc.PublishRequest(subject, reply, data)
	}
	return s.nc.Publish(subject, data)
}

type deliveryReport chan *protocol.Frame

func (s *server) registerReport(subject string) (deliveryReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, context.Canceled
	}
	if len(s.reports) >= s.cfg.MaxInFlight {
		return nil, errors.New("too many pending delivery reports")
	}
	report := make(deliveryReport, 1)
	s.reports[subject] = report
	return report, nil
}

func (s *server) removeReport(subject string) {
	s.mu.Lock()
	delete(s.reports, subject)
	s.mu.Unlock()
}

// A late report may race with cancellation. Never close this channel or block
// the shared subscription while the caller is no longer listening.
func (r deliveryReport) deliver(data []byte) {
	f, err := protocol.UnmarshalFrame(data)
	if err != nil || f.Header.Type != protocol.FrameData || !f.Header.Flags.IsEOF() {
		f = nil
	}
	select {
	case r <- f:
	default:
	}
}

func (r deliveryReport) wait(ctx, session context.Context, timeout time.Duration) (*protocol.Frame, error) {
	select {
	case f := <-r:
		if f == nil {
			return nil, errors.New("invalid delivery report")
		}
		return f, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-session.Done():
		return nil, context.Cause(session)
	case <-time.After(timeout):
		return nil, context.DeadlineExceeded
	}
}
