package agent

import (
	"bytes"
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

type probeStream struct {
	net.Conn
	sendCtx    context.Context
	cancelSend context.CancelCauseFunc
	writeErr   error
	failWrite  int
	writes     int
	readCancel bool
	closed     chan struct{}
	closeOnce  sync.Once
}

func (s *probeStream) Context() context.Context { return s.sendCtx }
func (s *probeStream) StreamID() quic.StreamID  { return 0 }
func (s *probeStream) SetDeadline(d time.Time) error {
	return s.Conn.SetReadDeadline(d)
}
func (s *probeStream) CancelRead(quic.StreamErrorCode) {
	s.readCancel = true
	_ = s.Conn.Close()
}
func (s *probeStream) CancelWrite(quic.StreamErrorCode) {}
func (s *probeStream) Write(p []byte) (int, error) {
	s.writes++
	if s.writes == s.failWrite {
		s.cancelSend(s.writeErr)
		return 0, s.writeErr
	}
	return len(p), nil
}
func (s *probeStream) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return nil
}

func newProbeStream(t *testing.T) (*probeStream, net.Conn) {
	t.Helper()
	clientConn, peer := net.Pipe()
	ctx, cancel := context.WithCancelCause(context.Background())
	t.Cleanup(func() {
		cancel(nil)
		_ = clientConn.Close()
		_ = peer.Close()
	})
	return &probeStream{Conn: clientConn, sendCtx: ctx, cancelSend: cancel, closed: make(chan struct{})}, peer
}

func TestStopInterruptsUploadDelay(t *testing.T) {
	stream, peer := newProbeStream(t)
	var response bytes.Buffer
	reply, err := protocol.NewOpen(protocol.DestService, 1, 2, protocol.ResponseRequired, protocol.FlagEOF, []byte("early response"))
	if err != nil {
		t.Fatal(err)
	}
	_ = protocol.WriteFrame(&response, reply)
	go func() {
		stream.cancelSend(&quic.StreamError{Remote: true, ErrorCode: 9})
		<-stream.closed
		_, _ = peer.Write(response.Bytes())
		_ = peer.Close()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result := exchangeOnStream(ctx, stream, ExchangeRequest{
		Chunks: []string{"head", "never send"}, DelayMS: 5000, ResponseMode: "required",
	}, time.Now())
	if result.Error != "" || len(result.RequestFrames) != 1 || len(result.ResponseFrames) != 1 {
		t.Fatalf("STOP did not interrupt delay and preserve response: %+v", result)
	}
}

func TestGenericStopPreservesResponseModeValidation(t *testing.T) {
	for _, tc := range []struct {
		mode    string
		body    string
		wantErr string
	}{
		{mode: "none"},
		{mode: "required", wantErr: "empty response stream"},
		{mode: "none", body: "unexpected", wantErr: "application frames"},
	} {
		t.Run(tc.mode+"/"+tc.wantErr, func(t *testing.T) {
			stream, peer := newProbeStream(t)
			stream.failWrite = 1
			stream.writeErr = &quic.StreamError{ErrorCode: 123, Remote: true}
			go func() {
				<-stream.closed
				defer peer.Close()
				if tc.body != "" {
					frame, _ := protocol.NewOpen(protocol.DestService, 1, 2, protocol.ResponseRequired, protocol.FlagEOF, []byte(tc.body))
					_ = protocol.WriteFrame(peer, frame)
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			result := exchangeOnStream(ctx, stream, ExchangeRequest{
				Chunks: []string{"request"}, ResponseMode: tc.mode,
			}, time.Now())
			if (tc.wantErr == "" && result.Error != "") || !strings.Contains(result.Error, tc.wantErr) {
				t.Fatalf("response mode validation changed: %+v", result)
			}
			if stream.readCancel {
				t.Fatal("STOP canceled the response read")
			}
		})
	}
}

func TestDelayedReaderCannotTurnTimeoutIntoResetAcknowledgement(t *testing.T) {
	stream, _ := newProbeStream(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	result := exchangeOnStream(ctx, stream, ExchangeRequest{Chunks: []string{"first", "last"}, ResetInputAfter: 1, ReadDelayMS: 500}, time.Now())
	if result.Termination != "" || !strings.Contains(result.Error, "not acknowledged") {
		t.Fatalf("false reset acknowledgement: %+v", result)
	}
}

func TestInvalidUploadReleasesDelayedReader(t *testing.T) {
	stream, _ := newProbeStream(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	result := exchangeOnStream(ctx, stream, ExchangeRequest{Chunks: []string{strings.Repeat("x", 65536)}, ReadDelayMS: 30000}, time.Now())
	if ctx.Err() != nil || !strings.Contains(result.Error, "build frame") || !stream.readCancel {
		t.Fatalf("unfinished upload %+v", result)
	}
}
