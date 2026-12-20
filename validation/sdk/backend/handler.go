package backend

import (
	"context"
	"errors"
	"log"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// ServeExchange dispatches a decoded OPEN and owns the stream until both
// halves have been retired. Transport adapters call it once per request.
func ServeExchange(ctx context.Context, p *Peer, first *protocol.Frame, stream Stream, handle Handler) {
	if first == nil || first.Header.Type != protocol.FrameOpen {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return
	}
	serve(ctx, startExchange(p, first, stream), handle)
}

func serve(ctx context.Context, x *Exchange, handle Handler) {
	err := handle(ctx, x)
	if ctx.Err() != nil {
		return
	}
	if err := x.finishResponse(err); err != nil {
		h := x.Open.Header
		log.Printf("backend exchange from %s group=%d route=%d: %v", x.Peer.RemoteAddr(), h.Group, h.RouteKey, err)
	}
	x.finishReading()
}

// The handler has returned and no longer owns either half. A one-way request
// gets an empty FIN. With a required response we can send a gateway error only
// before OPEN. After that point a reset is the only unambiguous failure.
func (x *Exchange) finishResponse(handlerErr error) error {
	if x.Open.Header.Response == protocol.ResponseNone {
		x.output = closed
		return errors.Join(handlerErr, x.stream.Close())
	}
	if x.output == closed {
		return handlerErr
	}
	if handlerErr == nil {
		handlerErr = errors.New("handler returned without a final response")
	}
	if x.output == streaming {
		x.output = closed
		x.stream.CancelWrite(1)
		return handlerErr
	}
	rejection, err := protocol.NewOpen(
		protocol.DestGateway, 0, protocol.ControlGatewayError,
		protocol.ResponseNone, protocol.FlagEOF, []byte("backend handler failed"),
	)
	if err != nil {
		return errors.Join(handlerErr, err)
	}
	return errors.Join(handlerErr, x.WriteFrame(rejection))
}

func (x *Exchange) finishReading() {
	if x.input != receivedEOF {
		x.StopReading()
		return
	}
	x.stream.FinishRead()
}
