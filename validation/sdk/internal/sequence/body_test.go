package sequence

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type readFunc func([]byte) (int, error)

func (f readFunc) Read(b []byte) (int, error) { return f(b) }

type shortSink struct{}

func (shortSink) Write([]byte) (int, error) { return 1, nil }

func TestBodyProgressAndFailures(t *testing.T) {
	var final bool
	var got bytes.Buffer
	send := func(data []byte, last bool) error { got.Write(data); final = last; return nil }
	if err := SendFrom(readFunc(func([]byte) (int, error) { return 0, nil }), send); !errors.Is(err, io.ErrNoProgress) {
		t.Fatal(err)
	}
	ending := func(err error) io.Reader { return readFunc(func(b []byte) (int, error) { return copy(b, "ok"), err }) }
	if err := SendFrom(ending(io.ErrUnexpectedEOF), send); err != io.ErrUnexpectedEOF || final || got.String() != "ok" {
		t.Fatalf("manufactured EOF: %v", err)
	}
	if err := SendFrom(ending(io.EOF), send); err != nil || !final || got.String() != "okok" {
		t.Fatal(err)
	}
	n, err := Copy(shortSink{}, func() ([]byte, error) { return []byte("short"), nil })
	if n != 1 || err != io.ErrShortWrite {
		t.Fatalf("short write: %d %v", n, err)
	}
	if Finish(bytes.NewReader([]byte("extra"))) == nil {
		t.Fatal("accepted bytes following EOF")
	}
}
