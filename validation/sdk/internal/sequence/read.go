// Package sequence checks the ordering of frames within one half of an exchange.
package sequence

import (
	"errors"
	"io"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// ErrExpectedOpen identifies a continuation where a new stream had to begin.
var ErrExpectedOpen = errors.New("expected OPEN at the beginning of the stream")

// ErrExpectedData identifies a repeated OPEN in a continuation.
var ErrExpectedData = errors.New("expected DATA after OPEN")

// ReadOpen returns io.EOF for a stream with no application frames. Only the
// caller knows whether an empty response is legal for this exchange.
func ReadOpen(r io.Reader) (*protocol.Frame, error) {
	f, err := protocol.ReadFrame(r)
	if err != nil {
		return nil, err
	}
	if f.Header.Type != protocol.FrameOpen {
		return nil, ErrExpectedOpen
	}
	return f, nil
}

// ReadData expects a continuation after a frame without FlagEOF. A transport
// FIN at this point is a truncated message, even at a frame boundary.
func ReadData(r io.Reader) (*protocol.Frame, error) {
	f, err := protocol.ReadFrame(r)
	if err == io.EOF {
		return nil, io.ErrUnexpectedEOF
	}
	if err != nil {
		return nil, err
	}
	if f.Header.Type != protocol.FrameData {
		return nil, ErrExpectedData
	}
	return f, nil
}
