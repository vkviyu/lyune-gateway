package protocol

import (
	"encoding/binary"
	"errors"
	"io"
)

const (
	ControlBindChannel uint8 = 0x24
	ControlJoinGroup   uint8 = 0x40
	DatagramChannels         = 8
	DatagramHeaderSize       = 2
	datagramType       byte  = 0x02
)

var ErrInvalidChannel = errors.New("datagram channel out of range")

// BuildGroupBinding encodes a backend-authorized room membership change.
// Membership belongs to a connection token, even for a multi-device user.
func BuildGroupBinding(group uint64, members []ConnToken) ([]byte, error) {
	const prefix = 8 + 2
	const width = len(ConnToken{})
	if len(members) > (MaxBodySize-prefix)/width {
		return nil, ErrBodyTooLarge
	}
	body := make([]byte, prefix+len(members)*width)
	binary.BigEndian.PutUint64(body, group)
	binary.BigEndian.PutUint16(body[8:], uint16(len(members)))
	for i, t := range members {
		copy(body[prefix+i*width:], t[:])
	}
	return body, nil
}

// BuildChannelBinding binds a connection-local channel to an existing group.
func BuildChannelBinding(channel uint8, group uint64) ([]byte, error) {
	if channel >= DatagramChannels {
		return nil, ErrInvalidChannel
	}
	return binary.BigEndian.AppendUint64([]byte{channel}, group), nil
}

// AppendDatagram appends one Lyune datagram, independent of stream framing.
// The caller must still honor the negotiated QUIC datagram size.
func AppendDatagram(dst []byte, channel uint8, payload []byte) ([]byte, error) {
	if channel >= DatagramChannels {
		return dst, ErrInvalidChannel
	}
	dst = append(dst, datagramType, channel)
	return append(dst, payload...), nil
}

// ParseDatagram returns a payload view borrowed from data.
func ParseDatagram(data []byte) (uint8, []byte, error) {
	if len(data) < DatagramHeaderSize {
		return 0, nil, io.ErrUnexpectedEOF
	}
	if data[0] != datagramType {
		return 0, nil, ErrUnknownFrameType
	}
	if data[1] >= DatagramChannels {
		return 0, nil, ErrInvalidChannel
	}
	return data[1], data[DatagramHeaderSize:], nil
}
