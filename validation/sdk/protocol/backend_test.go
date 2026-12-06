package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

type stalledWriter struct{}

func (stalledWriter) Write([]byte) (int, error) { return 0, nil }

func TestOpenRoundTrip(t *testing.T) {
	want, err := NewOpen(DestService, 1, 2, ResponseRequired, FlagEOF|FlagReport, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}

	var wire bytes.Buffer
	if err := WriteFrame(&wire, want); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(&wire)
	if err != nil {
		t.Fatal(err)
	}

	if got.Header != want.Header || !bytes.Equal(got.Body, want.Body) {
		t.Fatalf("roundtrip mismatch: got=%+v want=%+v", got, want)
	}
}

func TestResponseNoneRoundTrip(t *testing.T) {
	want, err := NewOpen(DestGateway, 0, byte(ControlSessionOnline), ResponseNone, FlagEOF, []byte("event"))
	if err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	if err := WriteFrame(&wire, want); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(&wire)
	if err != nil {
		t.Fatal(err)
	}
	if got.Header.Response != ResponseNone {
		t.Fatalf("response mode = %d, want none", got.Header.Response)
	}
}

func TestWriteFrameCompletesShortWrites(t *testing.T) {
	want, err := NewOpen(DestPeer, 0, 0, ResponseNone, FlagEOF, []byte("complete frame"))
	if err != nil {
		t.Fatal(err)
	}
	wire := &shortWriter{limit: 3}
	if err := WriteFrame(wire, want); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(&wire.Buffer)
	if err != nil {
		t.Fatal(err)
	}
	if got.Header != want.Header || !bytes.Equal(got.Body, want.Body) {
		t.Fatalf("short-write roundtrip mismatch: got=%+v want=%+v", got, want)
	}
}

func TestWriteFrameRejectsStalledWriter(t *testing.T) {
	frame, err := NewData(FlagEOF, []byte("data"))
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(stalledWriter{}, frame); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("expected io.ErrShortWrite, got %v", err)
	}
}

func TestAuthContextAndGrant(t *testing.T) {
	request := make([]byte, AuthContextSize+5)
	token := ConnToken{0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xa0, 0xb0, 0xc0, 0xd0, 0xe0, 0xf0, 0x01}
	binary.BigEndian.PutUint16(request[0:2], 7)
	copy(request[2:18], token[:])
	copy(request[18:], "login")

	realm, decodedToken, opaque, err := ParseAuthContext(request)
	if err != nil || realm != 7 || decodedToken != token || string(opaque) != "login" {
		t.Fatalf("unexpected auth context realm=%d token=%s opaque=%q err=%v", realm, decodedToken, opaque, err)
	}

	grant, err := BuildAuthGrant(42, 3600, []byte("session"))
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.BigEndian.Uint64(grant[0:8]); got != 42 {
		t.Fatalf("dest id = %d", got)
	}
	if got := binary.BigEndian.Uint32(grant[8:12]); got != 3600 {
		t.Fatalf("ttl = %d", got)
	}
	if got := string(grant[12:]); got != "session" {
		t.Fatalf("opaque = %q", got)
	}
}

func TestTargetListRoundTrip(t *testing.T) {
	body, err := BuildTargetList([]uint64{11, 22}, []byte("message"))
	if err != nil {
		t.Fatal(err)
	}
	targets, payload, err := ParseTargetList(body)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 || targets[0] != 11 || targets[1] != 22 || string(payload) != "message" {
		t.Fatalf("unexpected targets=%v payload=%q", targets, payload)
	}
}

func TestParseSessionLifecycle(t *testing.T) {
	body := make([]byte, LifecycleSize)
	token := ConnToken{0xff, 0xee, 0xdd, 0xcc, 0xbb, 0xaa, 0x99, 0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11, 0x00}
	binary.BigEndian.PutUint16(body[0:2], 7)
	copy(body[2:18], token[:])
	binary.BigEndian.PutUint64(body[18:26], 42)
	binary.BigEndian.PutUint64(body[26:34], uint64(1_700_000_000))
	binary.BigEndian.PutUint64(body[34:42], uint64(1_700_000_123))
	binary.BigEndian.PutUint64(body[42:50], 9)
	body[50] = 5
	event, err := ParseSessionLifecycle(body)
	if err != nil || event.Realm != 7 || event.ConnToken != token || event.DestID != 42 || event.Sequence != 9 || event.Reason != 5 {
		t.Fatalf("unexpected lifecycle event: %#v, %v", event, err)
	}
}

func TestStreamingFramesRoundTrip(t *testing.T) {
	open, _ := NewOpen(DestService, 1, 0, ResponseRequired, 0, []byte("first"))
	last, _ := NewData(FlagEOF, []byte("last"))

	var wire bytes.Buffer
	if err := WriteFrame(&wire, open); err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(&wire, last); err != nil {
		t.Fatal(err)
	}

	firstDecoded, err := ReadFrame(&wire)
	if err != nil {
		t.Fatal(err)
	}
	lastDecoded, err := ReadFrame(&wire)
	if err != nil {
		t.Fatal(err)
	}
	if firstDecoded.Header.Type != FrameOpen || firstDecoded.Header.Flags.IsEOF() {
		t.Fatalf("unexpected OPEN: %+v", firstDecoded.Header)
	}
	if lastDecoded.Header.Type != FrameData || !lastDecoded.Header.Flags.IsEOF() {
		t.Fatalf("unexpected DATA: %+v", lastDecoded.Header)
	}
}

func TestRejectsReservedFields(t *testing.T) {
	_, err := ReadFrame(bytes.NewReader([]byte{0x00, 0x80, 0, 0, 0x01, 0, 1, 0}))
	if !errors.Is(err, ErrReservedBits) {
		t.Fatalf("expected reserved bits error, got %v", err)
	}

	_, err = ReadFrame(bytes.NewReader([]byte{0x00, 0, 0, 0, 0x01, 2, 1, 0}))
	if !errors.Is(err, ErrUnknownResponse) {
		t.Fatalf("expected response mode error, got %v", err)
	}

	_, err = ReadFrame(bytes.NewReader([]byte{0x01, byte(FlagReport), 0, 0}))
	if !errors.Is(err, ErrReservedBits) {
		t.Fatalf("expected DATA report error, got %v", err)
	}
}
