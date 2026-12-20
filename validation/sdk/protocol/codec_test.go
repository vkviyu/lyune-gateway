package protocol

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestFlagValidationAgreesAcrossCodecs(t *testing.T) {
	for _, kind := range []FrameType{FrameOpen, FrameData} {
		for value := 0; value <= 255; value++ {
			flags := Flags(value)
			var err error
			if kind == FrameOpen {
				_, err = NewOpen(DestGateway, 0, 0, ResponseRequired, flags, nil)
			} else {
				_, err = NewData(flags, nil)
			}
			_, encodeErr := MarshalFrame(&Frame{Header: Header{Type: kind, Flags: flags}})
			_, readErr := ReadFrame(bytes.NewReader([]byte{byte(kind), byte(flags), 0, 0, 0, 0, 0, 0}))
			valid := flags&^(FlagEOF|FlagReport|FlagUnreliable) == 0 && (kind == FrameOpen || flags&FlagReport == 0)
			for _, e := range []error{err, encodeErr, readErr} {
				if valid && e != nil || !valid && !errors.Is(e, ErrReservedBits) {
					t.Fatalf("kind %d flags %02x: construct %v, marshal %v, read %v", kind, flags, err, encodeErr, readErr)
				}
			}
		}
	}
}

func TestTruncationAtEveryByte(t *testing.T) {
	first, err := NewOpen(DestService, 1, 2, ResponseRequired, 0, []byte("head"))
	if err != nil {
		t.Fatal(err)
	}
	tail, err := NewData(FlagEOF, []byte("tail"))
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range []*Frame{first, tail} {
		encoded, err := MarshalFrame(frame)
		if err != nil {
			t.Fatal(err)
		}
		for i := range encoded {
			_, err := ReadFrame(bytes.NewReader(encoded[:i]))
			want := io.ErrUnexpectedEOF
			if i == 0 {
				want = io.EOF
			}
			if !errors.Is(err, want) {
				t.Fatalf("frame %d at byte %d: got %v, want %v", frame.Header.Type, i, err, want)
			}
		}
	}
}

func TestUnmarshalFrameRequiresExactMessage(t *testing.T) {
	f, err := NewOpen(DestService, 1, 2, ResponseRequired, FlagEOF, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := MarshalFrame(f)
	if err != nil {
		t.Fatal(err)
	}
	got, err := UnmarshalFrame(encoded)
	if err != nil || got.Header != f.Header || !bytes.Equal(got.Body, f.Body) {
		t.Fatalf("round trip: %+v, %v", got, err)
	}
	for _, bad := range [][]byte{nil, encoded[:len(encoded)-1], append(bytes.Clone(encoded), 0), append(bytes.Clone(encoded), encoded...)} {
		if _, err := UnmarshalFrame(bad); err == nil {
			t.Fatalf("accepted %x", bad)
		}
	}
}
