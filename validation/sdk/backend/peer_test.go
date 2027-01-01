package backend

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/sequence"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestPeerControlsAndReports(t *testing.T) {
	ctx := t.Context()
	tokens := []protocol.ConnToken{{0x90, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, {0xfe, 9}}
	var last *protocol.Frame
	peer := NewPeer("adapter", func(ctx context.Context, frames []*protocol.Frame) (*protocol.Frame, error) {
		if len(frames) != 1 || !frames[0].Header.Flags.IsEOF() {
			t.Fatal("expected one complete control")
		}
		last = frames[0]
		if last.Header.Flags&protocol.FlagReport == 0 {
			return nil, nil
		}
		var report []byte
		var err error
		if last.Header.DestKind == protocol.DestGateway {
			report, err = protocol.BuildTokenList(tokens[1:])
		} else {
			report, err = protocol.BuildTargetList([]uint64{404}, nil)
		}
		if err != nil {
			return nil, err
		}
		return protocol.NewData(protocol.FlagEOF, report)
	})
	group, err := protocol.BuildGroupBinding(123, tokens)
	if err != nil {
		t.Fatal(err)
	}
	for code, op := range map[uint8]func(context.Context, uint64, []protocol.ConnToken) error{
		protocol.ControlJoinGroup: peer.JoinGroup, protocol.ControlLeaveGroup: peer.LeaveGroup,
	} {
		if err := op(ctx, 123, tokens); err != nil {
			t.Fatal(err)
		}
		if last.Header.DestKind != protocol.DestGateway || last.Header.RouteKey != code || !bytes.Equal(group, last.Body) {
			t.Fatalf("bad membership control: %+v", last)
		}
	}
	missing, err := peer.KickOffWithReport(ctx, tokens)
	if err != nil || len(missing) != 1 || missing[0] != tokens[1] || last.Header.RouteKey != protocol.ControlKickOff || !bytes.Equal(group[8:], last.Body) {
		t.Fatalf("wrong kick report: %v %v", missing, err)
	}
	if err := peer.KickOff(ctx, tokens); err != nil || last.Header.Flags != protocol.FlagEOF {
		t.Fatalf("kick: %v", err)
	}
	for dest, send := range map[protocol.DestKind]func(context.Context, []uint64, []byte) ([]uint64, error){
		protocol.DestPeer: peer.PushWithReport, protocol.DestMulticast: peer.MulticastWithReport,
	} {
		ids, err := send(ctx, []uint64{5, 404}, []byte("data"))
		if err != nil || len(ids) != 1 || ids[0] != 404 || last.Header.DestKind != dest {
			t.Fatalf("delivery diagnostics: %v %v", ids, err)
		}
	}
	if err := peer.MulticastDatagram(ctx, []uint64{33}, nil); err != nil || last.Header.Flags != protocol.FlagEOF|protocol.FlagUnreliable {
		t.Fatalf("datagram: %v", err)
	}
}

func TestPeerValidatesBeforeDispatch(t *testing.T) {
	peer := NewPeer("test", func(context.Context, []*protocol.Frame) (*protocol.Frame, error) {
		t.Fatal("called transport for invalid request")
		return nil, nil
	})
	many := make([]uint64, MaxStreamTargets+1)
	body, err := protocol.BuildTargetList(many, nil)
	if err != nil {
		t.Fatal(err)
	}
	open, _ := protocol.NewOpen(protocol.DestPeer, 0, 0, protocol.ResponseNone, 0, body)
	data, _ := protocol.NewData(protocol.FlagEOF, nil)
	for _, fs := range [][]*protocol.Frame{nil, {nil}, {open}, {data}, {open, open}, {open, data, data}, {open, data}} {
		if _, err := peer.SendFrames(t.Context(), fs...); err == nil {
			t.Fatalf("accepted bad sequence: %v", fs)
		}
	}
	if err := peer.PushFrom(t.Context(), many, bytes.NewReader(nil)); !errors.Is(err, ErrTooManyStreamTargets) {
		t.Fatal(err)
	}
	if err := peer.PushFrom(t.Context(), many[:1], bytes.NewReader(nil)); err == nil {
		t.Fatal("implicit buffering on batch-only transport")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := peer.Push(ctx, many, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestPushBodiesCheckedBeforeDispatch(t *testing.T) {
	peer := NewPeer("test", func(context.Context, []*protocol.Frame) (*protocol.Frame, error) {
		t.Fatal("malformed push reached the transport")
		return nil, nil
	})
	for _, tc := range []struct {
		kind       protocol.DestKind
		group, key uint8
		body       []byte
	}{
		{protocol.DestPeer, 0, 0, nil},
		{protocol.DestMulticast, 0, 0, []byte{0, 1, 9}},
		{protocol.DestGateway, 1, protocol.ControlKickOff, []byte{0, 0}},
		{protocol.DestGateway, 0, protocol.ControlKickOff, []byte{0, 0, 1}},
		{protocol.DestGateway, 0, protocol.ControlJoinGroup, make([]byte, 9)},
		{protocol.DestGateway, 0, protocol.ControlLeaveGroup, make([]byte, 11)},
	} {
		f, err := protocol.NewOpen(tc.kind, tc.group, tc.key, protocol.ResponseNone, protocol.FlagEOF, tc.body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := peer.SendFrames(t.Context(), f); err == nil {
			t.Fatalf("accepted invalid push %+v", tc)
		}
	}
}

func TestDirectReportEndsAtTransportFIN(t *testing.T) {
	f, err := protocol.NewData(protocol.FlagEOF, []byte{0, 0})
	if err != nil {
		t.Fatal(err)
	}
	data, err := protocol.MarshalFrame(f)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readDeliveryReport(bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if _, err := readDeliveryReport(bytes.NewReader(append(data, 0))); !errors.Is(err, sequence.ErrTrailingBytes) {
		t.Fatalf("accepted bytes after report: %v", err)
	}
	data[1] = 0
	if _, err := readDeliveryReport(bytes.NewReader(data)); err == nil {
		t.Fatal("accepted unfinished report")
	}
}

func TestDeliveryReportsMustBeComplete(t *testing.T) {
	for _, body := range [][]byte{{}, {0, 1}, {0, 0, 7}} {
		peer := NewPeer("bad", func(context.Context, []*protocol.Frame) (*protocol.Frame, error) {
			return protocol.NewData(protocol.FlagEOF, body)
		})
		if _, err := peer.PushWithReport(t.Context(), []uint64{7}, nil); err == nil {
			t.Fatal("accepted invalid target report")
		}
		if _, err := peer.KickOffWithReport(t.Context(), []protocol.ConnToken{{7}}); err == nil {
			t.Fatal("accepted invalid token report")
		}
	}
}
