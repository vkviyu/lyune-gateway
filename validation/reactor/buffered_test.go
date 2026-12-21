package reactor

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

type exchangeProbe struct {
	input, output             []*protocol.Frame
	stopped, finished, closed bool
}

func (p *exchangeProbe) ReadData() (*protocol.Frame, error) {
	if len(p.input) == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	v := p.input[0]
	p.input = p.input[1:]
	return v, nil
}
func (p *exchangeProbe) WriteFrame(f *protocol.Frame) error {
	p.output = append(p.output, f)
	return nil
}
func (p *exchangeProbe) Close() error       { p.closed = true; return nil }
func (p *exchangeProbe) FinishRead()        { p.finished = true }
func (p *exchangeProbe) CancelRead(uint64)  { p.stopped = true }
func (p *exchangeProbe) CancelWrite(uint64) { p.closed = true }

func TestBufferedHandlerReceivesCompleteRequestsOnce(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limit  int
		mode   protocol.ResponseMode
		called bool
	}{
		{"complete", 6, protocol.ResponseRequired, true},
		{"oversize", 3, protocol.ResponseRequired, false},
		{"one-way", 6, protocol.ResponseNone, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := New()
			calls := 0
			reply := bytes.Repeat([]byte("ok"), 40000)
			app.HandleBuffered(1, 2, tc.limit, func(_ context.Context, r Request) ([]byte, error) {
				calls++
				if string(r.Body) != "abcdef" || r.Response != tc.mode || r.Peer.RemoteAddr() != "test" {
					t.Fatal("unexpected request")
				}
				return reply, nil
			})
			head, _ := protocol.NewOpen(protocol.DestService, 1, 2, tc.mode, 0, []byte("ab"))
			middle, _ := protocol.NewData(0, []byte("cd"))
			end, _ := protocol.NewData(protocol.FlagEOF, []byte("ef"))
			p := &exchangeProbe{input: []*protocol.Frame{middle, end}}
			backend.ServeExchange(t.Context(), backend.NewPeer("test", nil), head, p, app.Handler())
			if calls > 1 || (calls == 1) != tc.called || !p.closed || p.finished != tc.called || p.stopped == tc.called {
				t.Fatalf("calls=%d probe=%+v", calls, p)
			}
			switch {
			case !tc.called:
				if len(p.output) != 1 || p.output[0].Header.RouteKey != protocol.ControlGatewayError {
					t.Fatal("missing rejection")
				}
			case tc.mode == protocol.ResponseNone:
				if len(p.output) != 0 {
					t.Fatal("sent a body for a one-way request")
				}
			default:
				if len(p.output) != 2 || p.output[0].Header.Flags.IsEOF() || p.output[1].Header.Type != protocol.FrameData || !p.output[1].Header.Flags.IsEOF() {
					t.Fatal("large response framing")
				}
				if !bytes.Equal(bytes.Join([][]byte{p.output[0].Body, p.output[1].Body}, nil), reply) {
					t.Fatal("wrong response body")
				}
			}
		})
	}
}
