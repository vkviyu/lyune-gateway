package backend

import (
	"errors"
	"io"

	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/jsonbody"
	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/sequence"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// The bulk readers own the entire request, including OPEN. Refuse to silently
// duplicate the first chunk or assemble a body after a partial manual read.
func (x *Exchange) nextBody() ([]byte, error) {
	if !x.readStarted {
		x.readStarted = true
		return x.Open.Body, nil
	}
	f, err := x.ReadData()
	if err != nil {
		return nil, err
	}
	return f.Body, nil
}

func (x *Exchange) checkBody() error {
	if x.readStarted || x.input == stopped {
		return errors.New("request body already consumed or stopped")
	}
	return nil
}

// ReadAll collects OPEN and DATA up to limit. If a frame exceeds the limit,
// unread input is stopped and the application can still send a rejection.
func (x *Exchange) ReadAll(limit int) ([]byte, error) {
	if err := x.checkBody(); err != nil {
		return nil, err
	}
	if limit < 0 {
		return nil, errors.New("negative request limit")
	}
	b, err := sequence.Collect(x.nextBody, limit)
	if err != nil {
		x.StopReading()
	}
	return b, err
}

// ReadJSON reads the entire request once, enforcing the same byte limit and
// exclusive ownership as ReadAll. A decoding error consumes the request but
// leaves the response side writable. On error it returns the zero value of T.
func (x *Exchange) ReadJSON[T any](limit int) (T, error) {
	body, err := x.ReadAll(limit)
	if err != nil {
		var zero T
		return zero, err
	}
	return jsonbody.Decode[T](body)
}

// CopyRequest streams OPEN and DATA to dst. Choose this, ReadAll, ReadJSON,
// or manually consume x.Open.Body and subsequent ReadData frames.
func (x *Exchange) CopyRequest(dst io.Writer) (int64, error) {
	if err := x.checkBody(); err != nil {
		return 0, err
	}
	n, err := sequence.Copy(dst, x.nextBody)
	if err != nil {
		x.StopReading()
	}
	return n, err
}

// RespondBytes splits a complete response into as few frames as possible.
func (x *Exchange) RespondBytes(data []byte) error {
	for len(data) > protocol.MaxBodySize {
		if err := x.Respond(data[:protocol.MaxBodySize], false); err != nil {
			return err
		}
		data = data[protocol.MaxBodySize:]
	}
	return x.Respond(data, true)
}

// RespondFrom writes chunks as src produces them. The handler owns src and
// should arrange for a blocked Read to return when its context is canceled.
func (x *Exchange) RespondFrom(src io.Reader) error {
	if x.Open.Header.Response == protocol.ResponseNone || x.Open.Header.DestKind != protocol.DestService {
		return errors.New("response requires a service request expecting a reply")
	}
	if x.output == closed {
		return io.ErrClosedPipe
	}
	return sequence.SendFrom(src, x.Respond)
}
