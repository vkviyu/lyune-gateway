package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/sequence"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

type cancellationStream struct {
	net.Conn
	sendCtx    context.Context
	cancelSend context.CancelCauseFunc
	writeErr   error
	closeErr   error
	closeCause error
	readErr    error
	failWrite  int
	writes     int
	deadline   time.Time
	readCancel bool
	closed     chan struct{}
	closeOnce  sync.Once
}

func (s *cancellationStream) Context() context.Context { return s.sendCtx }
func (s *cancellationStream) StreamID() quic.StreamID  { return 0 }
func (s *cancellationStream) SetDeadline(d time.Time) error {
	s.deadline = d
	return s.Conn.SetReadDeadline(d)
}
func (s *cancellationStream) CancelRead(quic.StreamErrorCode) {
	s.readCancel = true
	_ = s.Conn.Close()
}
func (s *cancellationStream) CancelWrite(quic.StreamErrorCode) {}
func (s *cancellationStream) Write(p []byte) (int, error) {
	s.writes++
	if s.writes == s.failWrite {
		s.cancelSend(s.writeErr)
		return 0, s.writeErr
	}
	return len(p), nil
}
func (s *cancellationStream) Close() error {
	s.cancelSend(s.closeCause)
	s.closeOnce.Do(func() { close(s.closed) })
	return s.closeErr
}
func (s *cancellationStream) Read(p []byte) (int, error) {
	if s.readErr != nil {
		<-s.closed
		return 0, s.readErr
	}
	return s.Conn.Read(p)
}

func newCancellationStream(t *testing.T) (*cancellationStream, net.Conn) {
	t.Helper()
	clientConn, peer := net.Pipe()
	ctx, cancel := context.WithCancelCause(context.Background())
	t.Cleanup(func() {
		cancel(nil)
		_ = clientConn.Close()
		_ = peer.Close()
	})
	return &cancellationStream{Conn: clientConn, sendCtx: ctx, cancelSend: cancel, closed: make(chan struct{})}, peer
}

func testOpen(t *testing.T, dest protocol.DestKind, route uint8, body string) *protocol.Frame {
	t.Helper()
	frame, err := protocol.NewOpen(dest, 1, route, protocol.ResponseRequired, protocol.FlagEOF, []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	return frame
}

func runSDKCancellationMode(t *testing.T, mode string, ctx context.Context, stream RequestStream) (string, error) {
	t.Helper()
	request := testOpen(t, protocol.DestService, 2, "request")
	switch mode {
	case "oneshot":
		frame, err := ExchangeOnStream(ctx, stream, request)
		if err != nil {
			return "", err
		}
		return string(frame.Body), nil
	case "body":
		header, body, err := ExchangeStreamBody(ctx, stream, request)
		if err != nil {
			return "", err
		}
		if header.DestKind == protocol.DestGateway && header.RouteKey == protocol.ControlGatewayError {
			return "", &GatewayError{Reason: string(body)}
		}
		return string(body), nil
	case "none":
		return "", SendNoResponseOnStream(ctx, stream, request)
	default:
		t.Fatal("unknown mode")
		return "", nil
	}
}

func TestSDKRemoteUploadCancellationPreservesResponse(t *testing.T) {
	for _, mode := range []string{"oneshot", "body", "none"} {
		for _, phase := range []string{"write", "close", "typed-close"} {
			for _, outcome := range []string{"response", "reset", "connection", "deadline", "gateway-error"} {
				t.Run(mode+"/"+phase+"/"+outcome, func(t *testing.T) {
					stream, peer := newCancellationStream(t)
					stop := &quic.StreamError{StreamID: 0, ErrorCode: 0x123, Remote: true}
					switch phase {
					case "write":
						stream.failWrite = 1
						stream.writeErr = fmt.Errorf("wrapped: %w", stop)
					case "close":
						stream.closeErr = errors.New("close called for canceled stream 0")
						stream.closeCause = stop
					case "typed-close":
						stream.closeErr = stop
					}
					var wantErr string
					switch outcome {
					case "reset":
						stream.readErr = &quic.StreamError{StreamID: 0, ErrorCode: 0x456, Remote: true}
						wantErr = stream.readErr.Error()
					case "connection":
						stream.readErr = &quic.ApplicationError{ErrorCode: 0x789, ErrorMessage: "peer connection failed", Remote: true}
						wantErr = "peer connection failed"
					case "deadline":
						wantErr = "deadline"
					default:
						go func() {
							<-stream.closed
							defer peer.Close()
							if mode == "none" && outcome == "response" {
								return
							}
							dest, route, body := protocol.DestService, uint8(2), "response after STOP"
							if outcome == "gateway-error" {
								dest, route, body = protocol.DestGateway, protocol.ControlGatewayError, "route rejected"
							}
							frame, _ := protocol.NewOpen(dest, 1, route, protocol.ResponseRequired, protocol.FlagEOF, []byte(body))
							_ = protocol.WriteFrame(peer, frame)
						}()
						if outcome == "gateway-error" && mode != "oneshot" {
							wantErr = "route rejected"
						}
					}
					timeout := time.Second
					if outcome == "deadline" {
						timeout = 20 * time.Millisecond
					}
					ctx, cancel := context.WithTimeout(context.Background(), timeout)
					defer cancel()
					body, err := runSDKCancellationMode(t, mode, ctx, stream)
					if outcome == "deadline" {
						if err == nil || (!strings.Contains(err.Error(), "deadline") && !strings.Contains(err.Error(), "timeout")) {
							t.Fatalf("expected response timeout, got %v", err)
						}
					} else if wantErr != "" {
						if err == nil || !strings.Contains(err.Error(), wantErr) {
							t.Fatalf("want %q, got body=%q err=%v", wantErr, body, err)
						}
					} else if err != nil {
						t.Fatal(err)
					} else if mode != "none" {
						want := "response after STOP"
						if outcome == "gateway-error" {
							want = "route rejected"
						}
						if body != want {
							t.Fatalf("response lost: %q", body)
						}
					}
					if outcome != "deadline" && stream.readCancel {
						t.Fatal("STOP canceled the response read")
					}
				})
			}
		}
	}
}

func TestSDKLocalAndConnectionUploadErrorsAreNotSuppressed(t *testing.T) {
	for _, mode := range []string{"oneshot", "body", "none"} {
		for _, phase := range []string{"write", "close"} {
			for _, failure := range []error{
				&quic.StreamError{ErrorCode: 77, Remote: false},
				&quic.ApplicationError{ErrorCode: 88, ErrorMessage: "connection gone", Remote: true},
				io.ErrClosedPipe,
			} {
				t.Run(fmt.Sprintf("%s/%s/%T", mode, phase, failure), func(t *testing.T) {
					stream, _ := newCancellationStream(t)
					if phase == "write" {
						stream.failWrite, stream.writeErr = 1, failure
					} else {
						stream.closeErr, stream.closeCause = failure, failure
					}
					ctx, cancel := context.WithTimeout(context.Background(), time.Second)
					defer cancel()
					_, err := runSDKCancellationMode(t, mode, ctx, stream)
					if err == nil || !strings.Contains(err.Error(), failure.Error()) {
						t.Fatalf("upload failure lost: %v", err)
					}
				})
			}
		}
	}
}

func TestCallerCancellationInterruptsResponseWithoutDeadline(t *testing.T) {
	for _, mode := range []string{"oneshot", "body", "none"} {
		t.Run(mode, func(t *testing.T) {
			stream, _ := newCancellationStream(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				_, err := runSDKCancellationMode(t, mode, ctx, stream)
				result <- err
			}()
			select {
			case <-stream.closed:
				cancel()
			case <-time.After(2 * time.Second):
				t.Fatal("upload never finished")
			}
			select {
			case err := <-result:
				if !errors.Is(err, context.Canceled) || !stream.readCancel {
					t.Fatalf("cancel returned %v, read canceled %v", err, stream.readCancel)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("caller cancellation left stream blocked")
			}
		})
	}
}

func TestServiceRejectionRequiresEOFAndFIN(t *testing.T) {
	for _, mode := range []protocol.ResponseMode{protocol.ResponseRequired, protocol.ResponseNone} {
		for _, tc := range []struct {
			name  string
			flags protocol.Flags
			tail  string
			want  error
		}{
			{"complete", protocol.FlagEOF, "", nil},
			{"missing-eof", 0, "", errMissingEOF},
			{"trailing", protocol.FlagEOF, "x", sequence.ErrTrailingBytes},
		} {
			t.Run(fmt.Sprintf("%d/%s", mode, tc.name), func(t *testing.T) {
				wire, peer := newCancellationStream(t)
				req := testOpen(t, protocol.DestService, 3, "request")
				req.Header.Response = mode
				rejection := testOpen(t, protocol.DestGateway, protocol.ControlGatewayError, "not admitted")
				rejection.Header.Flags = tc.flags
				go func() {
					defer peer.Close()
					_ = protocol.WriteFrame(peer, rejection)
					if tc.tail != "" {
						_, _ = io.WriteString(peer, tc.tail)
					}
				}()
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				s, err := startStream(ctx, wire, req)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				frame, err := s.RecvFrame()
				if frame != nil {
					t.Fatalf("rejection exposed as data: %v", frame)
				}
				if tc.want != nil {
					if !errors.Is(err, tc.want) || !wire.readCancel {
						t.Fatalf("malformed rejection: %v, canceled %v", err, wire.readCancel)
					}
					return
				}
				if gw, ok := errors.AsType[*GatewayError](err); !ok || gw.Reason != "not admitted" || wire.readCancel {
					t.Fatalf("complete rejection: %v, canceled %v", err, wire.readCancel)
				}
			})
		}
	}
}

func TestRawResponseLimitsAndEmptyFIN(t *testing.T) {
	for _, mode := range []string{"oneshot", "body", "none"} {
		t.Run(mode, func(t *testing.T) {
			wire, peer := newCancellationStream(t)
			go func() {
				<-wire.closed
				_ = peer.Close()
			}()
			_, err := runSDKCancellationMode(t, mode, t.Context(), wire)
			if mode == "none" {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("empty FIN without a required response: %v", err)
			}
		})
	}
	for _, extra := range []int{0, 1} {
		t.Run(fmt.Sprintf("limit+%d", extra), func(t *testing.T) {
			wire, peer := newCancellationStream(t)
			first := testOpen(t, protocol.DestService, 3, "")
			first.Header.Flags = 0
			chunk, _ := protocol.NewData(0, make([]byte, 32<<10))
			last, _ := protocol.NewData(protocol.FlagEOF, make([]byte, extra))
			go func() {
				defer peer.Close()
				_ = protocol.WriteFrame(peer, first)
				for range DefaultMessageLimit / len(chunk.Body) {
					if err := protocol.WriteFrame(peer, chunk); err != nil {
						return
					}
				}
				_ = protocol.WriteFrame(peer, last)
			}()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			h, body, err := ExchangeStreamBody(ctx, wire, testOpen(t, protocol.DestService, 3, "request"))
			if extra > 0 {
				if !errors.Is(err, protocol.ErrMessageTooLarge) || body != nil || h != (protocol.Header{}) {
					t.Fatalf("oversized response leaked data: %v %d %v", h, len(body), err)
				}
			} else if err != nil || len(body) != DefaultMessageLimit || h != first.Header {
				t.Fatalf("exact limit: %v %d %v", h, len(body), err)
			}
		})
	}
}
