package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
)

const (
	AuthContextSize = 18
	AuthGrantSize   = 12
	LifecycleSize   = 51
)

type AuthGrant struct {
	// DestID identifies the admitted client for routing subsequent .peer pushes.
	DestID uint64
	// TTLSeconds is the lifetime of the gateway admission lease in seconds.
	TTLSeconds uint32
	// Opaque carries application data from the authentication backend to the
	// client, such as a session token or user profile.
	Opaque []byte
}

type SessionLifecycle struct {
	Realm       uint16
	ConnToken   ConnToken
	DestID      uint64
	ConnectedAt int64
	OccurredAt  int64
	Sequence    uint64
	Reason      uint8
}

// ConnToken is an opaque 128-bit Gateway connection identity. Its process incarnation
// prevents a restarted Gateway from colliding with stale presence or kick state.
type ConnToken [16]byte

func (t ConnToken) String() string { return fmt.Sprintf("%x", t[:]) }

// ParseAuthContext decodes the gateway-owned prefix on an auth request and
// returns the opaque application payload that follows it.
func ParseAuthContext(body []byte) (realm uint16, connToken ConnToken, opaque []byte, err error) {
	if len(body) < AuthContextSize {
		return 0, ConnToken{}, nil, io.ErrUnexpectedEOF
	}
	realm = binary.BigEndian.Uint16(body[0:2])
	copy(connToken[:], body[2:18])
	return realm, connToken, body[18:], nil
}

// BuildAuthGrant prepends the gateway-owned admission fields to an opaque
// application response. The gateway reads the prefix and forwards all bytes.
func BuildAuthGrant(destID uint64, ttlSeconds uint32, opaque []byte) ([]byte, error) {
	if len(opaque) > MaxBodySize-AuthGrantSize {
		return nil, ErrBodyTooLarge
	}
	body := make([]byte, AuthGrantSize+len(opaque))
	binary.BigEndian.PutUint64(body[0:8], destID)
	binary.BigEndian.PutUint32(body[8:12], ttlSeconds)
	copy(body[AuthGrantSize:], opaque)
	return body, nil
}

func ParseSessionLifecycle(body []byte) (SessionLifecycle, error) {
	if len(body) < LifecycleSize {
		return SessionLifecycle{}, io.ErrUnexpectedEOF
	}
	event := SessionLifecycle{
		Realm:       binary.BigEndian.Uint16(body[0:2]),
		DestID:      binary.BigEndian.Uint64(body[18:26]),
		ConnectedAt: int64(binary.BigEndian.Uint64(body[26:34])),
		OccurredAt:  int64(binary.BigEndian.Uint64(body[34:42])),
		Sequence:    binary.BigEndian.Uint64(body[42:50]),
		Reason:      body[50],
	}
	copy(event.ConnToken[:], body[2:18])
	return event, nil
}

// BuildTargetList creates the prefix carried by a backend-originated .peer
// OPEN frame and appends the payload unchanged.
func BuildTargetList(targets []uint64, payload []byte) ([]byte, error) {
	if len(targets) > (MaxBodySize-2)/8 {
		return nil, ErrBodyTooLarge
	}
	total := 2 + len(targets)*8 + len(payload)
	if total > MaxBodySize {
		return nil, ErrBodyTooLarge
	}
	body := make([]byte, total)
	binary.BigEndian.PutUint16(body[0:2], uint16(len(targets)))
	for index, target := range targets {
		offset := 2 + index*8
		binary.BigEndian.PutUint64(body[offset:offset+8], target)
	}
	copy(body[2+len(targets)*8:], payload)
	return body, nil
}

// ParseAuthGrant decodes a ControlAuthSuccess body. The prefix contains a big-endian
// uint64 destination ID followed by a big-endian uint32 lease duration in seconds. The
// remaining bytes hold opaque application data.
func ParseAuthGrant(body []byte) (destID uint64, ttlSeconds uint32, opaque []byte, err error) {
	if len(body) < AuthGrantSize {
		return 0, 0, nil, io.ErrUnexpectedEOF
	}
	return binary.BigEndian.Uint64(body[0:8]), binary.BigEndian.Uint32(body[8:12]), body[AuthGrantSize:], nil
}

// ParseTargetList decodes the body of a .peer push. A big-endian uint16 count precedes
// that many big-endian uint64 destination IDs. The returned payload is the slice of
// body following the IDs.
func ParseTargetList(body []byte) (targets []uint64, payload []byte, err error) {
	if len(body) < 2 {
		return nil, nil, io.ErrUnexpectedEOF
	}
	count := int(binary.BigEndian.Uint16(body[0:2]))
	prefix := 2 + count*8
	if len(body) < prefix {
		return nil, nil, io.ErrUnexpectedEOF
	}
	targets = make([]uint64, count)
	for index := range targets {
		offset := 2 + index*8
		targets[index] = binary.BigEndian.Uint64(body[offset : offset+8])
	}
	return targets, body[prefix:], nil
}
