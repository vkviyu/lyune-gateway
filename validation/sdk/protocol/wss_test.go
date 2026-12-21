package protocol

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"
)

func TestWSSRecordWireVectors(t *testing.T) {
	tests := []struct {
		wire   string
		record WSSRecord
	}{
		{"0101010000000000000000040000000000000003616263", WSSRecord{Type: WSSStream, FIN: true, StreamID: 4, Payload: []byte("abc")}},
		{"0101000000000000000000010000000000000000", WSSRecord{Type: WSSStream, StreamID: 1}},
		{"010200003ffffffffffffffd89abcdef00000000", WSSRecord{Type: WSSReset, StreamID: WSSStreamLimit - 3, Code: 0x89abcdef}},
		{"0103000000000000000000000000000100000000", WSSRecord{Type: WSSStop, Code: 1}},
		{"01040000000000000000000000000000000000030203ff", WSSRecord{Type: WSSEphemeral, Payload: []byte{2, 3, 255}}},
	}
	for _, tt := range tests {
		want, err := hex.DecodeString(tt.wire)
		if err != nil {
			t.Fatal(err)
		}
		got, err := MarshalWSSRecord(tt.record)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("encode: %x, %v", got, err)
		}
		r, err := UnmarshalWSSRecord(want)
		if err != nil || r.Type != tt.record.Type || r.StreamID != tt.record.StreamID || r.FIN != tt.record.FIN || r.Code != tt.record.Code || !bytes.Equal(r.Payload, tt.record.Payload) {
			t.Fatalf("decode: %+v %v", r, err)
		}
	}
}
func TestWSSRejectsInvalidRecords(t *testing.T) {
	f := WSSRecord{Type: WSSStream, Payload: make([]byte, WSSMaxPayload)}
	wire, err := MarshalWSSRecord(f)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = UnmarshalWSSRecord(wire); err != nil {
		t.Fatal(err)
	}
	for _, r := range []WSSRecord{
		{}, {Type: WSSStream, StreamID: 2}, {Type: WSSStop, StreamID: 3},
		{Type: WSSStream, StreamID: WSSStreamLimit}, {Type: WSSStream, Code: 2},
		{Type: WSSReset, FIN: true}, {Type: WSSStop, Payload: []byte{0}},
		{Type: WSSEphemeral, StreamID: 1}, {Type: WSSEphemeral, Code: 1}, {Type: WSSEphemeral, FIN: true},
		{Type: WSSStream, Payload: make([]byte, WSSMaxPayload+1)},
	} {
		if _, err := MarshalWSSRecord(r); !errors.Is(err, ErrInvalidWSSRecord) {
			t.Fatal("accepted invalid record", r.Type)
		}
	}
	for _, offset := range []int{0, 1, 2, 3, 4, 11, 12, 19} {
		b := bytes.Clone(wire)
		b[offset] = 255
		if _, err := UnmarshalWSSRecord(b); !errors.Is(err, ErrInvalidWSSRecord) {
			t.Fatalf("accepted invalid byte %d", offset)
		}
	}
	for _, b := range [][]byte{nil, wire[:19], wire[:len(wire)-1], append(wire, 0)} {
		if _, err := UnmarshalWSSRecord(b); !errors.Is(err, ErrInvalidWSSRecord) {
			t.Fatal("invalid length accepted")
		}
	}
}
