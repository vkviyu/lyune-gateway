package protocol

import (
	"encoding/binary"
	"io"
)

const (
	targetCountSize = 2
	targetIDSize    = 8
)

func targetPrefixSize(count int) int { return targetCountSize + count*targetIDSize }

// BuildTargetList creates the prefix carried by a backend-originated .peer
// OPEN frame and appends the payload unchanged.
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

// ParseTargetList decodes the body of a .peer push. A big-endian uint16 count precedes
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
