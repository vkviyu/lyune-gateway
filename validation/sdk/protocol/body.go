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

// AuthGrant is the result of a successful admission.
type AuthGrant struct {
	// DestID identifies the admitted client for routing subsequent .peer pushes.
	DestID uint64
	// TTLSeconds is the lifetime of the gateway admission lease in seconds.
	TTLSeconds uint32
	// Opaque carries application data from the authentication backend to the
	// client, such as a session token or user profile.
	Opaque []byte
}

// SessionLifecycle identifies one change in admission state on one connection.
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
	copy(connToken[:], body[2:AuthContextSize])
	return realm, connToken, body[AuthContextSize:], nil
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

// ParseAuthGrant decodes a ControlAuthSuccess body. The prefix contains a big-endian
// uint64 destination ID followed by a big-endian uint32 lease duration in seconds. The
// remaining bytes hold opaque application data.
func ParseAuthGrant(body []byte) (destID uint64, ttlSeconds uint32, opaque []byte, err error) {
	if len(body) < AuthGrantSize {
		return 0, 0, nil, io.ErrUnexpectedEOF
	}
	return binary.BigEndian.Uint64(body[0:8]), binary.BigEndian.Uint32(body[8:12]), body[AuthGrantSize:], nil
}

// ParseSessionLifecycle reads the fixed gateway-owned lifecycle prefix.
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
	copy(event.ConnToken[:], body[2:AuthContextSize])
	return event, nil
}
