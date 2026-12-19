package sequence

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestOpenAndContinuation(t *testing.T) {
	open, err := protocol.NewOpen(protocol.DestService, 1, 2, protocol.ResponseRequired, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := protocol.NewData(protocol.FlagEOF, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	if _, err := ReadOpen(&wire); !errors.Is(err, io.EOF) {
		t.Fatalf("empty response: %v", err)
	}
	if _, err := ReadData(&wire); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected continuation: %v", err)
	}
	for _, frame := range []*protocol.Frame{open, data, data, open} {
		if err := protocol.WriteFrame(&wire, frame); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ReadOpen(&wire); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadData(&wire); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadOpen(&wire); err == nil {
		t.Fatal("stream began with DATA")
	}
	if _, err := ReadData(&wire); err == nil {
		t.Fatal("accepted OPEN after OPEN")
	}
	wire.WriteByte(1)
	if _, err := ReadData(&wire); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}
