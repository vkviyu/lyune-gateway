package im

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/reactor"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	IMGroup          = 1
	IMRoute          = 2
	AdmissionSeconds = 3600
	SessionDuration  = 24 * time.Hour
)

type Service struct {
	store         *Store
	echoDelay     time.Duration
	presenceLease time.Duration
}

func NewService(store *Store, echoDelay, presenceLease time.Duration) *Service {
	return &Service{store: store, echoDelay: echoDelay, presenceLease: presenceLease}
}

func (s *Service) Register(app *reactor.App) {
	app.HandleAuth(s.handleAuth)
	app.HandleLifecycle(s.handleLifecycle)
	app.HandleService(IMGroup, IMRoute, s.handleCommand)
	app.HandleFallback(s.echo)
}

// Echo each fragment so transport validation can observe either half independently.
func (s *Service) echo(ctx context.Context, x *backend.Exchange) error {
	frame := x.Open
	for {
		if s.echoDelay > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(s.echoDelay):
			}
		}
		final := frame.Header.Flags.IsEOF()
		if x.Open.Header.Response == protocol.ResponseRequired {
			if err := x.Respond(fmt.Appendf(nil, "echo: %s", frame.Body), final); err != nil {
				return err
			}
		}
		if final {
			return nil
		}
		next, err := x.ReadData()
		if err != nil {
			return err
		}
		frame = next
	}
}

func (s *Service) handleLifecycle(ctx context.Context, event protocol.SessionLifecycle, online bool) error {
	if err := s.store.ApplyPresence(ctx, event, online, s.presenceLease); err != nil {
		return err
	}
	log.Printf("presence online=%t realm=%d dest_id=%d conn_token=%s reason=%d", online, event.Realm, event.DestID, event.ConnToken, event.Reason)
	return nil
}
