package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// ReadFrame reads and validates one complete lyune/2 frame. It returns io.EOF at a
// frame boundary and io.ErrUnexpectedEOF for a truncated header or body. An unknown
// enum value or invalid flag ends decoding. Callers should stop reading frames from
// that stream after a protocol error.
func ReadFrame(r io.Reader) (*Frame, error) {
	var prefix [DataHeaderSize]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}

	header := Header{
		Type:    FrameType(prefix[0]),
		Flags:   Flags(prefix[1]),
		BodyLen: binary.BigEndian.Uint16(prefix[2:4]),
	}

	if err := header.validatePrefix(); err != nil {
		if err == ErrUnknownFrameType {
			return nil, fmt.Errorf("%w: 0x%02x", err, header.Type)
		}
		return nil, err
	}
	if header.Type == FrameOpen {
		var suffix [OpenHeaderSize - DataHeaderSize]byte
		if err := readRemainder(r, suffix[:]); err != nil {
			return nil, err
		}
		header.DestKind = DestKind(suffix[0])
		header.Response = ResponseMode(suffix[1])
		header.Group = suffix[2]
		header.RouteKey = suffix[3]
		if err := header.validateRoute(); err != nil {
			return nil, err
		}
	}
	body := make([]byte, int(header.BodyLen))
	if err := readRemainder(r, body); err != nil {
		return nil, err
	}
	return &Frame{Header: header, Body: body}, nil
}

// UnmarshalFrame requires exactly one frame in a message-oriented payload.
// It rejects concatenated frames and trailing bytes.
func UnmarshalFrame(data []byte) (*Frame, error) {
	reader := bytes.NewReader(data)
	frame, err := ReadFrame(reader)
	if err != nil {
		return nil, err
	}
	if reader.Len() != 0 {
		return nil, errors.New("trailing bytes after frame")
	}
	return frame, nil
}

// Validate checks header values and actual body size without allocating a wire buffer.
// As in MarshalFrame, the length is derived from Body.
func (frame *Frame) Validate() error {
	if frame == nil {
		return errors.New("cannot marshal a nil frame")
	}
	return frame.Header.validate(len(frame.Body))
}

// MarshalFrame validates the frame and encodes its header and body in one contiguous
// byte slice.
func MarshalFrame(frame *Frame) ([]byte, error) {
	if err := frame.Validate(); err != nil {
		return nil, err
	}
	headerSize := DataHeaderSize
	if frame.Header.Type == FrameOpen {
		headerSize = OpenHeaderSize
	}

	encoded := make([]byte, headerSize+len(frame.Body))
	encoded[0] = byte(frame.Header.Type)
	encoded[1] = byte(frame.Header.Flags)
	binary.BigEndian.PutUint16(encoded[2:4], uint16(len(frame.Body)))
	if frame.Header.Type == FrameOpen {
		encoded[4] = byte(frame.Header.DestKind)
		encoded[5] = byte(frame.Header.Response)
		encoded[6] = frame.Header.Group
		encoded[7] = frame.Header.RouteKey
	}
	copy(encoded[headerSize:], frame.Body)
	return encoded, nil
}

// WriteFrame validates the frame and writes it in full, retrying short writes.
func WriteFrame(w io.Writer, frame *Frame) error {
	encoded, err := MarshalFrame(frame)
	if err != nil {
		return err
	}
	for len(encoded) > 0 {
		n, err := w.Write(encoded)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(encoded) {
			return io.ErrShortWrite
		}
		encoded = encoded[n:]
	}
	return nil
}

func readRemainder(r io.Reader, buf []byte) error {
	_, err := io.ReadFull(r, buf)
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}
