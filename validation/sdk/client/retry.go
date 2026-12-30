package client

import (
	"context"
	"errors"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/wss"
)

// DialWithQUICRetry behaves like [Dial] until an eligible QUIC failure.
// It then starts WSS and one fresh QUIC handshake together. Only the first
// successful connection gets opts. No credentials or requests are sent.
//
// If WSS wins while QUIC is still pending, the caller owns a non-nil retry.
// Call [QUICRetry.Wait] or [QUICRetry.Close] on it, including on authentication
// failure. A retry never changes, depends on or authenticates the WSS client.
// Without both endpoints this is equivalent to Dial.
func DialWithQUICRetry(ctx context.Context, cfg DialConfig, opts Options) (*Client, *QUICRetry, error) {
	return dial(ctx, cfg, opts, true)
}

// QUICRetry owns one unauthenticated handshake. After WSS wins, canceling
// the original dial context does not discard this candidate. Its lifetime is
// bounded by the original deadline and DefaultQUICAttemptTimeout from retry start.
type QUICRetry struct {
	ctx    context.Context
	cancel context.CancelFunc
	ready  <-chan handshake
}

// Wait claims the retry once, using separate push handlers. Canceling ctx
// discards the attempt. On success the caller owns the returned client.
func (r *QUICRetry) Wait(ctx context.Context, opts Options) (*Client, error) {
	defer r.Close()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case h, ok := <-r.ready:
		if !ok || r.ctx.Err() != nil {
			h.discard()
			return nil, r.stopped()
		}
		return h.client(ctx, opts)
	}
}

// Close releases an unclaimed attempt. It is safe to call repeatedly and
// never closes a client already returned by Wait.
func (r *QUICRetry) Close() { r.cancel() }

func (r *QUICRetry) stopped() error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	return context.Canceled
}

// An unbuffered handoff gives exactly one owner responsibility for closing
// a socket, including when cancellation races a successful handshake.
func startHandshake(ctx context.Context, open func(context.Context) handshake) <-chan handshake {
	ready := make(chan handshake)
	go func() {
		defer close(ready)
		h := open(ctx)
		select {
		case ready <- h:
		case <-ctx.Done():
			h.discard()
		}
	}()
	return ready
}

func raceFallback(ctx context.Context, cfg DialConfig, endpoint wss.Endpoint, opts Options, first error) (*Client, *QUICRetry, error) {
	// A returned retry can outlive Dial, but not its total time budget.
	deadline, _ := ctx.Deadline()
	if limit := time.Now().Add(DefaultQUICAttemptTimeout); limit.Before(deadline) {
		deadline = limit
	}
	qctx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	q := startHandshake(qctx, cfg.openQUIC)
	w := startHandshake(ctx, func(ctx context.Context) handshake { return cfg.openWSS(ctx, endpoint, first) })
	retry := &QUICRetry{ctx: qctx, cancel: cancel, ready: q}

	quicErr := first
	var wssErr error
race:
	for q != nil || w != nil {
		select {
		case <-ctx.Done():
			cancel()
			return nil, nil, ctx.Err()
		case h, ok := <-q:
			q = nil
			if !ok || qctx.Err() != nil {
				h.discard()
				h.err = retry.stopped()
			}
			cancel()
			if h.err == nil || !IsReachabilityError(h.err) {
				c, err := h.client(ctx, opts)
				return c, nil, err
			}
			quicErr = errors.Join(first, h.err)
		case h := <-w:
			w = nil
			if h.err == nil {
				c, err := h.client(ctx, opts)
				if err == nil && q != nil {
					return c, retry, nil
				}
				cancel()
				return c, nil, err
			}
			wssErr = h.err
			if !IsReachabilityError(wssErr) {
				cancel()
				break race
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return nil, nil, &DialError{QUIC: quicErr, WSS: wssErr}
}
