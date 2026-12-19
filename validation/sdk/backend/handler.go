package backend

import (
	"context"
	"errors"
	"io"
	"log"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func serveStream(ctx context.Context, p *Peer, stream exchangeStream, handle Handler) {
	x, err := openExchange(p, stream)
	if err != nil {
		return
	}
	if err := x.finishResponse(handle(ctx, x)); err != nil {
		h := x.Open.Header
		log.Printf("backend exchange from %s group=%d route=%d: %v", p.RemoteAddr(), h.Group, h.RouteKey, err)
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

// QUIC FIN can arrive after the frame carrying FlagEOF. Consume it after the
// response so quic-go can retire the stream. A stopped reader is already done.
func (x *Exchange) finishReading() {
	if x.input != receivedEOF {
		x.StopReading()
		return
	}
	var trailing [1]byte
	if n, err := x.stream.Read(trailing[:]); n != 0 || err != io.EOF {
		x.stream.CancelRead(1)
	}
}
