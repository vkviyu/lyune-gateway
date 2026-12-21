package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// A binary WebSocket message carries exactly one record. Its payload may
// contain only part of a Lyune frame, or several frames of the same stream.
const (
	WSSSubprotocol        = "lyune.v2"
	WSSPath               = "/lyune/v2"
	WSSHeaderSize         = 20
	WSSMaxPayload         = OpenHeaderSize + MaxBodySize
	WSSStreamLimit uint64 = 1 << 62
	wssVersion            = 1
)

type WSSRecordType uint8

const (
	WSSStream    WSSRecordType = 1
	WSSReset     WSSRecordType = 2
	WSSStop      WSSRecordType = 3
	WSSEphemeral WSSRecordType = 4
)

// WSSRecord uses the bidirectional QUIC stream numbering convention.
// Code is the application error code for RESET and STOP only.
type WSSRecord struct {
	Type     WSSRecordType
	FIN      bool
	StreamID uint64
	Code     uint32
	Payload  []byte
}

var ErrInvalidWSSRecord = errors.New("invalid Lyune WSS record")

func (r WSSRecord) validate() error {
	if r.StreamID >= WSSStreamLimit || r.StreamID&2 != 0 || len(r.Payload) > WSSMaxPayload {
		return ErrInvalidWSSRecord
	}
	switch r.Type {
	case WSSStream:
		if r.Code != 0 {
			return ErrInvalidWSSRecord
		}
	case WSSReset, WSSStop:
		if r.FIN || len(r.Payload) != 0 {
			return ErrInvalidWSSRecord
		}
	case WSSEphemeral:
		if r.FIN || r.StreamID != 0 || r.Code != 0 {
			return ErrInvalidWSSRecord
		}
	default:
		return fmt.Errorf("%w: unknown type %d", ErrInvalidWSSRecord, r.Type)
	}
	return nil
}

// MarshalWSSRecord copies the payload into an owned binary message.
func MarshalWSSRecord(r WSSRecord) ([]byte, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	data := make([]byte, WSSHeaderSize+len(r.Payload))
	data[0], data[1] = wssVersion, byte(r.Type)
	if r.FIN {
		data[2] = 1
	}
	binary.BigEndian.PutUint64(data[4:12], r.StreamID)
	binary.BigEndian.PutUint32(data[12:16], r.Code)
	binary.BigEndian.PutUint32(data[16:20], uint32(len(r.Payload)))
	copy(data[WSSHeaderSize:], r.Payload)
	return data, nil
}

// UnmarshalWSSRecord checks all reserved bits and lengths. Payload borrows data.
func UnmarshalWSSRecord(data []byte) (WSSRecord, error) {
	if len(data) < WSSHeaderSize || len(data) > WSSHeaderSize+WSSMaxPayload ||
		data[0] != wssVersion || data[2] > 1 || data[3] != 0 ||
		int(binary.BigEndian.Uint32(data[16:20])) != len(data)-WSSHeaderSize {
		return WSSRecord{}, ErrInvalidWSSRecord
	}
	r := WSSRecord{Type: WSSRecordType(data[1]), FIN: data[2] == 1, StreamID: binary.BigEndian.Uint64(data[4:12]), Code: binary.BigEndian.Uint32(data[12:16]), Payload: data[WSSHeaderSize:]}
	if err := r.validate(); err != nil {
		return WSSRecord{}, err
	}
	return r, nil
}
