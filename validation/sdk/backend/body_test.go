package backend

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func TestBodyReadersAreExclusive(t *testing.T) {
	for _, method := range []string{"copy", "read", "manual", "limit"} {
		t.Run(method, func(t *testing.T) {
			x, s := newExchange(t, protocol.ResponseRequired, 0)
			for _, flags := range []protocol.Flags{0, protocol.FlagEOF} {
				f, _ := protocol.NewData(flags, []byte("tail"))
				if err := protocol.WriteFrame(&s.request, f); err != nil {
					t.Fatal(err)
				}
			}
			const expected = "headtailtail"
			var out bytes.Buffer
			switch method {
			case "copy":
				n, err := x.CopyRequest(&out)
				if err != nil || n != int64(len(expected)) || out.String() != expected {
					t.Fatalf("copy: %v %q", err, out.String())
				}
			case "read":
				got, err := x.ReadAll(len(expected))
				if err != nil || string(got) != expected {
					t.Fatalf("collect: %v %q", err, got)
				}
			case "manual":
				if _, err := x.ReadData(); err != nil {
					t.Fatal(err)
				}
			case "limit":
				got, err := x.ReadAll(4)
				if !errors.Is(err, protocol.ErrMessageTooLarge) || got != nil || s.stops != 1 {
					t.Fatalf("limit: %v %q", err, got)
				}
				if err := x.RespondBytes([]byte("too large")); err != nil || s.fins != 1 {
					t.Fatalf("reply after STOP: %v", err)
				}
			}
			if _, err := x.ReadAll(100); err == nil {
				t.Fatal("reread a partial body")
			}
			if _, err := x.CopyRequest(io.Discard); err == nil {
				t.Fatal("duplicated OPEN")
			}
		})
	}
}

func TestReadJSONBoundedUpload(t *testing.T) {
	const doc = `{"id":42}`
	type command struct {
		ID int `json:"id"`
	}
	for _, limit := range []int{len(doc), len(doc) - 1} {
		stream := new(testStream)
		open, _ := protocol.NewOpen(protocol.DestService, 1, 2, protocol.ResponseRequired, 0, []byte(doc[:4]))
		data, _ := protocol.NewData(protocol.FlagEOF, []byte(doc[4:]))
		if err := protocol.WriteFrame(&stream.request, data); err != nil {
			t.Fatal(err)
		}
		x := startExchange(nil, open, directStream{stream})
		got, err := x.ReadJSON[command](limit)
		if limit == len(doc) {
			if err != nil || got.ID != 42 {
				t.Fatalf("fragmented JSON: %+v, %v", got, err)
			}
		} else if !errors.Is(err, protocol.ErrMessageTooLarge) || got != (command{}) {
			t.Fatalf("expected byte limit, got %+v, %v", got, err)
		}
		if _, err := x.ReadAll(256); err == nil {
			t.Fatal("reread a consumed JSON document")
		}
	}

	x, wire := newExchange(t, protocol.ResponseRequired, protocol.FlagEOF)
	if _, err := x.ReadJSON[command](64); err == nil {
		t.Fatal("accepted malformed JSON")
	}
	if err := x.RespondBytes([]byte(`{"ok":false}`)); err != nil || wire.fins != 1 {
		t.Fatalf("could not reject invalid request: %v", err)
	}
}

func TestResponseHelpersSplitAndFinish(t *testing.T) {
	for _, size := range []int{0, protocol.MaxBodySize, protocol.MaxBodySize + 1, 160000} {
		payload := bytes.Repeat([]byte("s"), size)
		for _, stream := range []bool{false, true} {
			x, wire := newExchange(t, protocol.ResponseRequired, protocol.FlagEOF)
			var err error
			if stream {
				err = x.RespondFrom(bytes.NewReader(payload))
			} else {
				err = x.RespondBytes(payload)
			}
			if err != nil || wire.fins != 1 {
				t.Fatalf("size %d: %v", size, err)
			}
			var got bytes.Buffer
			for i := 0; ; i++ {
				f, err := protocol.ReadFrame(&wire.response)
				if err != nil || (i == 0) != (f.Header.Type == protocol.FrameOpen) {
					t.Fatalf("invalid sequence: %v", err)
				}
				got.Write(f.Body)
				if f.Header.Flags.IsEOF() {
					break
				}
			}
			if !bytes.Equal(payload, got.Bytes()) || wire.response.Len() != 0 {
				t.Fatalf("corrupt response: size %d", size)
			}
			if !errors.Is(x.RespondFrom(bytes.NewReader(nil)), io.ErrClosedPipe) {
				t.Fatal("accepted another response")
			}
		}
	}
}
