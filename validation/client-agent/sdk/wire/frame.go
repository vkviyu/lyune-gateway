package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	ALPN        = "lyune/2"
	MaxBodySize = 1<<16 - 1

	FlagEOF    Flags = 1 << 0
	FlagReport Flags = 1 << 1
	knownFlags       = FlagEOF | FlagReport | Flags(1<<2)

	FrameOpen FrameType = 0x00
	FrameData FrameType = 0x01

	DestGateway   DestKind = 0x00
	DestService   DestKind = 0x01
	DestPeer      DestKind = 0x02
	DestMulticast DestKind = 0x03

	ResponseRequired ResponseMode = 0x00
	ResponseNone     ResponseMode = 0x01

	ControlHeartbeat    uint8 = 0x00
	ControlHeartbeatAck uint8 = 0x01
	ControlPing         uint8 = 0x02
	ControlPong         uint8 = 0x03
	ControlAuthRequest  uint8 = 0x10
	ControlAuthSuccess  uint8 = 0x11
	ControlAuthFailure  uint8 = 0x12
	ControlKickOff      uint8 = 0x20
	ControlDisconnect   uint8 = 0x21
	ControlForceClose   uint8 = 0x22
	ControlRedirect     uint8 = 0x23
	ControlGatewayError uint8 = 0xF0
)

type (
	FrameType uint8

	DestKind uint8

	Flags uint8

	ResponseMode uint8

	Header struct {
		Type     FrameType    `json:"type"`
		Flags    Flags        `json:"flags"`
		BodyLen  uint16       `json:"body_len"`
		DestKind DestKind     `json:"dest_kind"`
		Response ResponseMode `json:"response_mode"`
		Group    uint8        `json:"group"`
		RouteKey uint8        `json:"route_key"`
	}

	Frame struct {
		Header Header `json:"header"`
		Body   []byte `json:"-"`
	}
)

func (f Flags) IsEOF() bool { return f&FlagEOF != 0 }

var (
	ErrUnknownFrameType = errors.New("unknown frame type")
	ErrUnknownDestKind  = errors.New("unknown destination kind")
	ErrUnknownResponse  = errors.New("unknown response mode")
	ErrReservedBits     = errors.New("reserved bits are set")
	ErrBodyTooLarge     = errors.New("frame body exceeds uint16")
)

func NewOpen(dest DestKind, group, routeKey uint8, response ResponseMode, flags Flags, body []byte) (*Frame, error) {
	if len(body) > MaxBodySize {
		return nil, ErrBodyTooLarge
	}
	if err := validateDest(dest); err != nil {
		return nil, err
	}
	if err := validateResponse(response); err != nil {
		return nil, err
	}
	return &Frame{
		Header: Header{
			Type:     FrameOpen,
			Flags:    flags,
			BodyLen:  uint16(len(body)),
			DestKind: dest,
			Response: response,
			Group:    group,
			RouteKey: routeKey,
		},
		Body: body,
	}, nil
}

func NewData(flags Flags, body []byte) (*Frame, error) {
	if len(body) > MaxBodySize {
		return nil, ErrBodyTooLarge
	}
	return &Frame{Header: Header{Type: FrameData, Flags: flags, BodyLen: uint16(len(body))}, Body: body}, nil
}

func ReadFrame(r io.Reader) (*Frame, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return nil, err
	}

	header := Header{
		Type:    FrameType(prefix[0]),
		Flags:   Flags(prefix[1]),
		BodyLen: binary.BigEndian.Uint16(prefix[2:4]),
	}
	if header.Flags&^knownFlags != 0 || (header.Type == FrameData && header.Flags&FlagReport != 0) {
		return nil, ErrReservedBits
	}

	switch header.Type {
	case FrameOpen:
		var suffix [4]byte
		if _, err := io.ReadFull(r, suffix[:]); err != nil {
			return nil, err
		}
		header.DestKind = DestKind(suffix[0])
		if err := validateDest(header.DestKind); err != nil {
			return nil, err
		}
		header.Response = ResponseMode(suffix[1])
		if err := validateResponse(header.Response); err != nil {
			return nil, err
		}
		header.Group = suffix[2]
		header.RouteKey = suffix[3]
	case FrameData:
	default:
		return nil, fmt.Errorf("%w: 0x%02x", ErrUnknownFrameType, header.Type)
	}

	body := make([]byte, int(header.BodyLen))
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return &Frame{Header: header, Body: body}, nil
}

func MarshalFrame(frame *Frame) ([]byte, error) {
	if len(frame.Body) > MaxBodySize {
		return nil, ErrBodyTooLarge
	}
	if frame.Header.Flags&^knownFlags != 0 || (frame.Header.Type == FrameData && frame.Header.Flags&FlagReport != 0) {
		return nil, ErrReservedBits
	}

	headerSize := 4
	if frame.Header.Type == FrameOpen {
		headerSize = 8
		if err := validateDest(frame.Header.DestKind); err != nil {
			return nil, err
		}
		if err := validateResponse(frame.Header.Response); err != nil {
			return nil, err
		}
	} else if frame.Header.Type != FrameData {
		return nil, ErrUnknownFrameType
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

func validateDest(dest DestKind) error {
	switch dest {
	case DestGateway, DestService, DestPeer, DestMulticast:
		return nil
	default:
		return fmt.Errorf("%w: 0x%02x", ErrUnknownDestKind, dest)
	}
}

func validateResponse(response ResponseMode) error {
	switch response {
	case ResponseRequired, ResponseNone:
		return nil
	default:
		return fmt.Errorf("%w: 0x%02x", ErrUnknownResponse, response)
	}
}

func ParseAuthGrant(body []byte) (destID uint64, ttlSeconds uint32, opaque []byte, err error) {
	if len(body) < 12 {
		return 0, 0, nil, io.ErrUnexpectedEOF
	}
	return binary.BigEndian.Uint64(body[0:8]), binary.BigEndian.Uint32(body[8:12]), body[12:], nil
}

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
