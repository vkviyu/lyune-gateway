package protocol

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	groupIDSize     = 8
	targetCountSize = 2
	targetIDSize    = 8
)

func targetPrefixSize(count int) int { return targetCountSize + count*targetIDSize }

// ValidatePushOpen checks a backend push or control and returns its target
// count without allocating a slice of IDs. Only deliveries carry a payload
// after the list. Group membership changes include an eight-byte group ID.
func (f *Frame) ValidatePushOpen() (int, error) {
	if err := f.Validate(); err != nil {
		return 0, err
	}
	h := f.Header
	if h.Type != FrameOpen || h.Response != ResponseNone {
		return 0, errors.New("expected push OPEN with no application response")
	}
	if h.Flags&FlagUnreliable != 0 && (h.DestKind != DestMulticast || !h.Flags.IsEOF()) {
		return 0, errors.New("unreliable delivery requires a single multicast frame")
	}
	switch h.DestKind {
	case DestPeer, DestMulticast:
		return targetCount(f.Body)
	case DestGateway:
		if h.Group != 0 || !h.Flags.IsEOF() {
			return 0, errors.New("expected a single backend control with group zero")
		}
		switch h.RouteKey {
		case ControlKickOff:
			return tokenCount(f.Body)
		case ControlJoinGroup, ControlLeaveGroup:
			if h.Flags&FlagReport != 0 {
				return 0, errors.New("group membership changes do not support reports")
			}
			if len(f.Body) < groupIDSize {
				return 0, io.ErrUnexpectedEOF
			}
			return tokenCount(f.Body[groupIDSize:])
		}
	}
	return 0, errors.New("unsupported push destination or control")
}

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
	count, err := targetCount(body)
	if err != nil {
		return nil, nil, err
	}
	prefix := targetPrefixSize(count)
	targets = make([]uint64, count)
	for index := range targets {
		offset := targetPrefixSize(index)
		targets[index] = binary.BigEndian.Uint64(body[offset : offset+targetIDSize])
	}
	return targets, body[prefix:], nil
}

func targetCount(body []byte) (int, error) {
	if len(body) < targetCountSize {
		return 0, io.ErrUnexpectedEOF
	}
	count := int(binary.BigEndian.Uint16(body))
	if len(body) < targetPrefixSize(count) {
		return 0, io.ErrUnexpectedEOF
	}
	return count, nil
}

// BuildGroupBinding encodes a backend-authorized room membership change.
// Membership belongs to a connection token, even for a multi-device user.
func BuildGroupBinding(group uint64, members []ConnToken) ([]byte, error) {
	body, err := buildTokenList(groupIDSize, members)
	if err != nil {
		return nil, err
	}
	binary.BigEndian.PutUint64(body, group)
	return body, nil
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

func tokenCount(b []byte) (int, error) {
	if len(b) < 2 {
		return 0, io.ErrUnexpectedEOF
	}
	n := int(binary.BigEndian.Uint16(b))
	size := 2 + n*len(ConnToken{})
	if len(b) < size {
		return 0, io.ErrUnexpectedEOF
	}
	if len(b) != size {
		return 0, errors.New("trailing bytes after token list")
	}
	return n, nil
}

// ParseTokenList requires an exact list with no trailing application data.
func ParseTokenList(b []byte) ([]ConnToken, error) {
	const width = len(ConnToken{})
	n, err := tokenCount(b)
	if err != nil {
		return nil, err
	}
	tokens := make([]ConnToken, n)
	for i := range tokens {
		copy(tokens[i][:], b[2+i*width:])
	}
	return tokens, nil
}
