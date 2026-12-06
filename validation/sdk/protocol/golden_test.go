package protocol

import (
	"bytes"
	"errors"
	"io"
	"os"
	"testing"
)

// Fixed bytes catch encoder and decoder changes that a round trip would conceal.
func TestStreamingWireBytes(t *testing.T) {
	raw, err := os.ReadFile("testdata/service-stream.bin")
	if err != nil {
		t.Fatal(err)
	}
	open, err := NewOpen(DestService, 1, 0, ResponseRequired, 0, []byte("head"))
	if err != nil {
		t.Fatal(err)
	}
	last, err := NewData(FlagEOF, []byte("tail"))
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	for _, frame := range []*Frame{open, last} {
		if err := WriteFrame(&out, frame); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(out.Bytes(), raw) {
		t.Fatalf("wire bytes = %x, want %x", out.Bytes(), raw)
	}
	for k := 1; k < OpenHeaderSize+len(open.Body); k++ {
		if _, err := ReadFrame(bytes.NewReader(raw[:k])); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated OPEN (%d bytes): %v", k, err)
		}
	}
}
