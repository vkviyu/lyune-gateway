package protocol

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	targetCountSize = 2
	targetIDSize    = 8
)

func targetPrefixSize(count int) int { return targetCountSize + count*targetIDSize }

// BuildTargetList creates the prefix carried by a backend-originated peer
// or multicast OPEN frame and appends the payload unchanged.
func BuildTargetList(targets []uint64, payload []byte) ([]byte, error) {
	if len(targets) > (MaxBodySize-targetCountSize)/targetIDSize {
		return nil, ErrBodyTooLarge
	}
	prefix := targetPrefixSize(len(targets))
	if len(payload) > MaxBodySize-prefix {
		return nil, ErrBodyTooLarge
	}
	body := make([]byte, prefix+len(payload))
	binary.BigEndian.PutUint16(body[:targetCountSize], uint16(len(targets)))
	for index, target := range targets {
		offset := targetPrefixSize(index)
		binary.BigEndian.PutUint64(body[offset:offset+targetIDSize], target)
	}
	copy(body[prefix:], payload)
	return body, nil
}

// ParseTargetList decodes the body of a peer or multicast push. A big-endian uint16 count precedes
// that many big-endian uint64 destination IDs. The returned payload is the slice of
// body following the IDs.
func ParseTargetList(body []byte) (targets []uint64, payload []byte, err error) {
	if len(body) < targetCountSize {
		return nil, nil, io.ErrUnexpectedEOF
	}
	count := int(binary.BigEndian.Uint16(body[:targetCountSize]))
	prefix := targetPrefixSize(count)
	if len(body) < prefix {
		return nil, nil, io.ErrUnexpectedEOF
	}
	targets = make([]uint64, count)
	for index := range targets {
		offset := targetPrefixSize(index)
		targets[index] = binary.BigEndian.Uint64(body[offset : offset+targetIDSize])
	}
	return targets, body[prefix:], nil
}

// BuildTokenList encodes a connection-scoped control or diagnostic list.
func BuildTokenList(tokens []ConnToken) ([]byte, error) {
	return buildTokenList(0, tokens)
}

func buildTokenList(offset int, tokens []ConnToken) ([]byte, error) {
	const width = len(ConnToken{})
	if len(tokens) > (MaxBodySize-offset-2)/width {
		return nil, ErrBodyTooLarge
	}
	b := make([]byte, offset+2+len(tokens)*width)
	binary.BigEndian.PutUint16(b[offset:], uint16(len(tokens)))
	for i, t := range tokens {
		copy(b[offset+2+i*width:], t[:])
	}
	return b, nil
}

// ParseTokenList requires an exact list with no trailing application data.
func ParseTokenList(b []byte) ([]ConnToken, error) {
	const width = len(ConnToken{})
	if len(b) < 2 {
		return nil, io.ErrUnexpectedEOF
	}
	n := int(binary.BigEndian.Uint16(b))
	if len(b) < 2+n*width {
		return nil, io.ErrUnexpectedEOF
	}
	if len(b) != 2+n*width {
		return nil, errors.New("trailing bytes after token list")
	}
	tokens := make([]ConnToken, n)
	for i := range tokens {
		copy(tokens[i][:], b[2+i*width:])
	}
	return tokens, nil
}
