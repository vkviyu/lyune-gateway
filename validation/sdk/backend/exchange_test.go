package backend

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// The two buffers model independent QUIC directions. Tracking FIN and resets
// separately catches accidental writes or a second read after STOP_SENDING.
type testStream struct {
	request, response          bytes.Buffer
	fins, stops, resets, reads int
	writeErr                   error
}

func (s *testStream) Read(p []byte) (int, error) { s.reads++; return s.request.Read(p) }
func (s *testStream) Write(p []byte) (int, error) {
	if s.writeErr != nil {
		return 0, s.writeErr
	}
	return s.response.Write(p)
}
func (s *testStream) Close() error                     { s.fins++; return nil }
func (s *testStream) CancelRead(quic.StreamErrorCode)  { s.stops++ }
func (s *testStream) CancelWrite(quic.StreamErrorCode) { s.resets++ }

func newExchange(t *testing.T, mode protocol.ResponseMode, flags protocol.Flags) (*Exchange, *testStream) {
	t.Helper()
	s := new(testStream)
	first, err := protocol.NewOpen(protocol.DestService, 7, 3, mode, flags, []byte("head"))
	if err != nil {
		t.Fatal(err)
	}
	if err := protocol.WriteFrame(&s.request, first); err != nil {
		t.Fatal(err)
	}
	x, err := openExchange(nil, s)
	if err != nil {
		t.Fatal(err)
	}
	return x, s
}

func TestExchangeInterleavesUploadAndResponse(t *testing.T) {
	x, s := newExchange(t, protocol.ResponseRequired, 0)
	last, err := protocol.NewData(protocol.FlagEOF, []byte("end"))
	if err != nil {
		t.Fatal(err)
	}
	if err := protocol.WriteFrame(&s.request, last); err != nil {
		t.Fatal(err)
	}
	if err := x.WriteFrame(last); err == nil {
		t.Fatal("accepted DATA before OPEN")
	}
	if err := x.Respond([]byte("one"), false); err != nil {
		t.Fatal(err)
	}
	if err := x.WriteFrame(x.Open); err == nil {
		t.Fatal("accepted another OPEN")
	}
	data, err := x.ReadData()
	if err != nil || string(data.Body) != "end" {
		t.Fatalf("continuation %v, error %v", data, err)
	}
	if _, err := x.ReadData(); err != io.EOF {
		t.Fatalf("after EOF: %v", err)
	}
	if err := x.Respond([]byte("two"), true); err != nil {
		t.Fatal(err)
	}
	if err := x.Respond(nil, true); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("late write: %v", err)
	}
	if err := x.finishResponse(nil); err != nil {
		t.Fatal(err)
	}
	x.finishReading()
	first, err := protocol.ReadFrame(&s.response)
	if err != nil || first.Header.Type != protocol.FrameOpen || first.Header.Flags.IsEOF() || first.Header.Group != 7 || first.Header.RouteKey != 3 || string(first.Body) != "one" {
		t.Fatalf("bad OPEN: %v, %v", first, err)
	}
	tail, err := protocol.ReadFrame(&s.response)
	if err != nil || tail.Header.Type != protocol.FrameData || !tail.Header.Flags.IsEOF() || string(tail.Body) != "two" {
		t.Fatalf("bad DATA: %v, %v", tail, err)
	}
	if s.fins != 1 || s.stops != 0 || s.resets != 0 || s.response.Len() != 0 {
		t.Fatalf("wrong terminal state: %+v", s)
	}
}

func TestStopReadingLeavesResponseWritable(t *testing.T) {
	x, s := newExchange(t, protocol.ResponseRequired, 0)
	before := s.reads
	x.StopReading()
	x.StopReading()
	if _, err := x.ReadData(); err != io.EOF {
		t.Fatalf("read after STOP: %v", err)
	}
	if err := x.Respond([]byte("rejected"), true); err != nil {
		t.Fatal(err)
	}
	x.finishReading()
	if s.stops != 1 || s.reads != before || s.fins != 1 || s.resets != 0 {
		t.Fatalf("wrong terminal state: %+v", s)
	}
}

func TestHandlerExit(t *testing.T) {
	failure := errors.New("internal detail that must stay private")
	t.Run("no response returns empty FIN", func(t *testing.T) {
		x, s := newExchange(t, protocol.ResponseNone, protocol.FlagEOF)
		if err := x.Respond(nil, true); err == nil {
			t.Fatal("one-way reply accepted")
		}
		if err := x.finishResponse(failure); !errors.Is(err, failure) {
			t.Fatal(err)
		}
		if s.fins != 1 || s.response.Len() != 0 || s.resets != 0 {
			t.Fatalf("unexpected output: %+v", s)
		}
	})
	t.Run("missing response emits gateway error", func(t *testing.T) {
		x, s := newExchange(t, protocol.ResponseRequired, protocol.FlagEOF)
		if err := x.finishResponse(nil); err == nil {
			t.Fatal("missing final response ignored")
		}
		f, err := protocol.ReadFrame(&s.response)
		if err != nil || f.Header.DestKind != protocol.DestGateway || f.Header.RouteKey != protocol.ControlGatewayError || string(f.Body) != "backend handler failed" || s.fins != 1 {
			t.Fatalf("gateway error: %v, %v", f, err)
		}
	})
	t.Run("partial reply resets without a second OPEN", func(t *testing.T) {
		x, s := newExchange(t, protocol.ResponseRequired, protocol.FlagEOF)
		if err := x.Respond([]byte("partial"), false); err != nil {
			t.Fatal(err)
		}
		n := s.response.Len()
		if err := x.finishResponse(failure); !errors.Is(err, failure) {
			t.Fatal(err)
		}
		if s.resets != 1 || s.fins != 0 || s.response.Len() != n {
			t.Fatalf("unexpected output: %+v", s)
		}
	})
	t.Run("write error is terminal", func(t *testing.T) {
		x, s := newExchange(t, protocol.ResponseRequired, protocol.FlagEOF)
		s.writeErr = failure
		err := x.Respond(nil, true)
		if !errors.Is(err, failure) {
			t.Fatal(err)
		}
		if err := x.finishResponse(err); !errors.Is(err, failure) {
			t.Fatal(err)
		}
		if s.resets != 1 || s.fins != 0 {
			t.Fatalf("unexpected output: %+v", s)
		}
	})
}

func TestMalformedInput(t *testing.T) {
	f, err := protocol.NewData(protocol.FlagEOF, nil)
	if err != nil {
		t.Fatal(err)
	}
	s := new(testStream)
	if err := protocol.WriteFrame(&s.request, f); err != nil {
		t.Fatal(err)
	}
	if _, err := openExchange(nil, s); err == nil || s.resets != 1 || s.stops != 1 {
		t.Fatalf("missing OPEN: %v, %+v", err, s)
	}
	x, s := newExchange(t, protocol.ResponseRequired, 0)
	if _, err := x.ReadData(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("missing DATA: %v", err)
	}
	x.finishReading()
	if s.stops != 1 {
		t.Fatalf("STOP count: %d", s.stops)
	}
	x, s = newExchange(t, protocol.ResponseRequired, protocol.FlagEOF)
	s.request.WriteByte(1)
	x.finishReading()
	if s.stops != 1 {
		t.Fatal("trailing bytes ignored")
	}
}
