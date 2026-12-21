package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/sequence"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// StreamOptions controls the two independent directions of a service call.
// The zero value starts a duplex exchange with an open upload.
type StreamOptions struct {
	EndSend    bool // Finish the upload with the OPEN body.
	NoResponse bool // Expect an empty FIN or a gateway rejection.
}

// Stream owns one service exchange. One reader and one writer may run
// concurrently. Always defer Close, including on early returns. The opening
// context controls the entire lifetime, with no implicit streaming deadline.
type Stream struct {
	ctx            context.Context
	wire           RequestStream
	noResponse     bool
	started        bool // owned by the reader
	mu             sync.Mutex
	sent, received bool
	stop           func() bool
	abortedRead    bool
}

// OpenStream sends the first chunk immediately. Send or Write appends DATA.
// End or CloseSend finishes the upload without interrupting Recv.
func (c *Client) OpenStream(ctx context.Context, group, routeKey uint8, first []byte, opts StreamOptions) (*Stream, error) {
	mode := protocol.ResponseRequired
	if opts.NoResponse {
		mode = protocol.ResponseNone
	}
	open, err := protocol.NewOpen(protocol.DestService, group, routeKey, mode, endFlag(opts.EndSend), first)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	wire, err := c.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("open service stream: %w", err)
	}
	return startStream(ctx, wire, open)
}

// RequestStream sends one request and returns the incremental response.
func (c *Client) RequestStream(ctx context.Context, group, routeKey uint8, body []byte) (*Stream, error) {
	return c.OpenStream(ctx, group, routeKey, body, StreamOptions{EndSend: true})
}

// RequestTo copies the response into dst as chunks arrive. A failing writer
// cancels only this exchange. The caller supplies any desired deadline.
func (c *Client) RequestTo(ctx context.Context, group, routeKey uint8, body []byte, dst io.Writer) (int64, error) {
	s, err := c.RequestStream(ctx, group, routeKey, body)
	if err != nil {
		return 0, err
	}
	defer s.Close()
	return s.WriteTo(dst)
}

func startStream(ctx context.Context, wire RequestStream, open *protocol.Frame) (*Stream, error) {
	s := &Stream{ctx: ctx, wire: wire, noResponse: open.Header.Response == protocol.ResponseNone}
	// Cancellation may precede registration, so the callback must not access stop.
	s.stop = context.AfterFunc(ctx, s.abort)
	if err := s.sendFrame(open); err != nil && !RemoteStreamError(err) {
		s.Close()
		return nil, err
	}
	return s, nil
}

func endFlag(final bool) protocol.Flags {
	if final {
		return protocol.FlagEOF
	}
	return 0
}

// Send writes one non-final DATA frame. Empty chunks are valid.
func (s *Stream) Send(chunk []byte) error { return s.sendData(chunk, false) }

// End writes one final DATA frame and half-closes the upload.
func (s *Stream) End(chunk []byte) error { return s.sendData(chunk, true) }

// CloseSend sends an empty final DATA frame.
func (s *Stream) CloseSend() error { return s.End(nil) }

func (s *Stream) sendData(data []byte, final bool) error {
	f, err := protocol.NewData(endFlag(final), data)
	if err != nil {
		return err
	}
	return s.sendFrame(f)
}

// SendFrom forwards a reader as DATA and ends the upload on EOF. It does
// not close src. If Read can block, arrange to interrupt it on cancellation.
// A single reader may receive responses concurrently with this method.
func (s *Stream) SendFrom(src io.Reader) error {
	if err := s.checkSend(); err != nil {
		return err
	}
	err := sequence.SendFrom(src, s.sendData)
	if err != nil && !RemoteStreamError(err) {
		s.Close()
	}
	return err
}

// Write implements io.Writer. Use io.Copy for large uploads, followed by
// CloseSend. Read the response concurrently for bidirectional protocols.
func (s *Stream) Write(b []byte) (int, error) {
	n := 0
	for len(b) > 0 {
		size := min(len(b), protocol.MaxBodySize)
		if err := s.Send(b[:size]); err != nil {
			return n, err
		}
		n += size
		b = b[size:]
	}
	return n, nil
}

func (s *Stream) checkSend() error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	done := s.sent
	s.mu.Unlock()
	if done {
		return io.ErrClosedPipe
	}
	return nil
}

func (s *Stream) sendFrame(f *protocol.Frame) error {
	if err := s.checkSend(); err != nil {
		return err
	}
	if err := protocol.WriteFrame(s.wire, f); err != nil {
		if s.ctx.Err() != nil {
			return s.ctx.Err()
		}
		if RemoteStreamError(err) {
			// STOP_SENDING may precede a valid early reply.
			s.finish(true)
			return err
		}
		s.Close()
		return fmt.Errorf("send service frame: %w", err)
	}
	if f.Header.Flags.IsEOF() {
		if err := FinishUpload(s.wire); err != nil {
			s.Close()
			if s.ctx.Err() != nil {
				return s.ctx.Err()
			}
			return fmt.Errorf("finish upload: %w", err)
		}
		s.finish(true)
	}
	return nil
}

// Recv returns one payload, including the first and last. A subsequent call
// returns io.EOF. For NoResponse the first successful read returns io.EOF.
func (s *Stream) Recv() ([]byte, error) {
	f, err := s.RecvFrame()
	if err != nil {
		return nil, err
	}
	return f.Body, nil
}

// ReadAll collects the remaining response within a byte limit. On overflow
// it cancels the exchange and never returns a partial body.
func (s *Stream) ReadAll(limit int) ([]byte, error) {
	if limit < 0 {
		return nil, errors.New("negative response limit")
	}
	b, err := sequence.Collect(s.Recv, limit)
	if err != nil {
		s.Close()
	}
	return b, err
}

// WriteTo copies all remaining response chunks into dst.
func (s *Stream) WriteTo(dst io.Writer) (int64, error) { return sequence.Copy(dst, s.Recv) }

// RecvFrame preserves the response header. OPEN/DATA ordering and premature
// FIN are validated here, independently of the upload lifecycle.
func (s *Stream) RecvFrame() (*protocol.Frame, error) {
	if err := s.ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	done, aborted := s.received, s.abortedRead
	s.mu.Unlock()
	if aborted {
		return nil, io.ErrClosedPipe
	}
	if done {
		return nil, io.EOF
	}
	f, err := s.readFrame()
	if err == nil && f.Header.Flags.IsEOF() {
		err = sequence.Finish(s.wire)
	}
	if err != nil {
		if err == io.EOF {
			s.finish(false)
		} else {
			s.Close()
		}
		if s.ctx.Err() != nil {
			return nil, s.ctx.Err()
		}
		return nil, err
	}
	if f.Header.Flags.IsEOF() {
		s.finish(false)
	}
	return f, nil
}

func (s *Stream) readFrame() (*protocol.Frame, error) {
	if s.started {
		return sequence.ReadData(s.wire)
	}
	f, err := sequence.ReadOpen(s.wire)
	if err == io.EOF && !s.noResponse {
		return nil, io.ErrUnexpectedEOF
	}
	if err != nil {
		return nil, err
	}
	s.started = true
	if f.Header.DestKind == protocol.DestGateway && f.Header.RouteKey == protocol.ControlGatewayError {
		return nil, &GatewayError{Reason: string(f.Body)}
	}
	if s.noResponse {
		return nil, errUnexpectedResponse
	}
	if f.Header.DestKind != protocol.DestService {
		return nil, errors.New("gateway returned an invalid service response")
	}
	return f, nil
}

func (s *Stream) finish(upload bool) {
	s.mu.Lock()
	if upload {
		s.sent = true
	} else {
		s.received = true
	}
	done := s.sent && s.received
	s.mu.Unlock()
	if done {
		s.stop()
	}
}

// Close releases both directions. It can also interrupt a blocked Send or Recv.
func (s *Stream) Close() error {
	s.stop()
	s.abort()
	return nil
}

func (s *Stream) abort() {
	s.mu.Lock()
	sent, received := s.sent, s.received
	if !received {
		s.abortedRead = true
	}
	s.sent, s.received = true, true
	s.mu.Unlock()
	if !received {
		s.wire.CancelRead(1)
	}
	if !sent {
		s.wire.CancelWrite(1)
	}
}
