package protocol

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestDatagramWire(t *testing.T) {
	const id = 0x0102030405060708
	members := []ConnToken{{1, 2}, {4, 5}}
	body, err := BuildGroupBinding(id, members)
	if err != nil || len(body) != 42 || !bytes.Equal(body[:10], []byte{1, 2, 3, 4, 5, 6, 7, 8, 0, 2}) || !bytes.Equal(body[10:26], members[0][:]) || !bytes.Equal(body[26:], members[1][:]) {
		t.Fatalf("unexpected membership %x: %v", body, err)
	}
	if _, err := BuildGroupBinding(id, make([]ConnToken, 4096)); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatal(err)
	}
	binding, err := BuildChannelBinding(7, id)
	if err != nil || !bytes.Equal(binding, []byte{7, 1, 2, 3, 4, 5, 6, 7, 8}) {
		t.Fatalf("binding %x: %v", binding, err)
	}
	if _, err := BuildChannelBinding(8, id); !errors.Is(err, ErrInvalidChannel) {
		t.Fatal(err)
	}
	data, err := AppendDatagram([]byte{9}, 7, []byte("xy"))
	if err != nil || !bytes.Equal(data, []byte{9, 2, 7, 'x', 'y'}) {
		t.Fatalf("datagram %x: %v", data, err)
	}
	ch, payload, err := ParseDatagram(data[1:])
	if err != nil || ch != 7 || string(payload) != "xy" {
		t.Fatalf("parsed %d %x: %v", ch, payload, err)
	}
	if _, err := AppendDatagram(nil, 8, nil); !errors.Is(err, ErrInvalidChannel) {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		data []byte
		want error
	}{{[]byte{2}, io.ErrUnexpectedEOF}, {[]byte{0, 0}, ErrUnknownFrameType}, {[]byte{2, 8}, ErrInvalidChannel}} {
		if _, _, err := ParseDatagram(tc.data); !errors.Is(err, tc.want) {
			t.Fatalf("invalid %x: %v", tc.data, err)
		}
	}
}
