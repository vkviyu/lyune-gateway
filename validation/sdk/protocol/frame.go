// Package protocol encodes and decodes Lyune Gateway's "lyune/2" wire format using only
// the Go standard library.
//
// Each bidirectional QUIC stream or equivalent logical stream carries one exchange. The
// opening OPEN frame has an eight-byte header containing the destination, response mode
// and route. Subsequent DATA frames use four-byte headers and inherit the destination.
// FlagEOF marks the last application frame in one direction.
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	// ALPN is the protocol identifier negotiated during the QUIC TLS handshake.
	ALPN                        = "lyune/2"
	OpenHeaderSize              = 8
	DataHeaderSize              = 4
	ControlSessionOnline  uint8 = 0x33
	ControlSessionOffline uint8 = 0x34

	// MaxBodySize is the largest frame body representable by the 16-bit length
	// field. Split larger payloads across an OPEN frame and subsequent DATA frames.
	MaxBodySize = 1<<16 - 1

	// FlagEOF marks the final application frame in the current direction.
	FlagEOF Flags = 1 << 0
	// FlagReport requests delivery diagnostics from the gateway. It is valid only
	// on OPEN frames.
	FlagReport     Flags = 1 << 1
	FlagUnreliable Flags = 1 << 2
	knownFlags           = FlagEOF | FlagReport | FlagUnreliable

	// FrameOpen starts an exchange with an eight-byte header that specifies the
	// destination and response mode.
	FrameOpen FrameType = 0x00
	// FrameData continues an exchange. After the frame type, its four-byte header
	// contains only flags and the body length.
	FrameData FrameType = 0x01

	// DestGateway addresses the gateway control plane. Header.RouteKey carries the
	// control code.
	DestGateway DestKind = 0x00
	// DestService addresses a backend service by group and route key within the
	// connection's realm.
	DestService DestKind = 0x01
	// DestPeer sends a backend-initiated push through the gateway to the listed
	// client destination IDs. Only backends can initiate these pushes.
	DestPeer DestKind = 0x02
	// DestMulticast sends a backend-initiated message to multicast groups through
	// the gateway. Only backends can initiate these deliveries.
	DestMulticast DestKind = 0x03

	// ResponseRequired requests one or more response frames ending with FlagEOF.
	ResponseRequired ResponseMode = 0x00
	// ResponseNone requests an empty FIN once the gateway accepts the exchange for
	// forwarding. The gateway can still return ControlGatewayError for a missing
	// route, missing admission or an exhausted quota.
	ResponseNone ResponseMode = 0x01

	// ControlHeartbeat requests a heartbeat acknowledgment from the gateway.
	ControlHeartbeat uint8 = 0x00
	// ControlHeartbeatAck acknowledges a client's heartbeat.
	ControlHeartbeatAck uint8 = 0x01
	// ControlPing asks the gateway to echo the body for a liveness or round-trip
	// check.
	ControlPing uint8 = 0x02
	// ControlPong returns the payload of a ControlPing.
	ControlPong uint8 = 0x03

	// ControlAuthRequest requests admission to the gateway. The client supplies
	// application-defined credentials in the body.
	ControlAuthRequest uint8 = 0x10
	// ControlAuthSuccess grants admission. ParseAuthGrant decodes its body.
	ControlAuthSuccess uint8 = 0x11
	// ControlAuthFailure denies admission and carries a human-readable reason.
	ControlAuthFailure uint8 = 0x12

	// ControlKickOff requests a forced disconnect. A backend identifies connections
	// by token. The gateway uses the same code to notify the affected client.
	ControlKickOff uint8 = 0x20
	// ControlDisconnect notifies the gateway that the client is disconnecting
	// gracefully. Send it with ResponseNone.
	ControlDisconnect uint8 = 0x21
	// ControlForceClose signals that the gateway is closing the connection after an
	// error.
	ControlForceClose uint8 = 0x22
	// ControlRedirect directs the client to reconnect to another gateway node and
	// authenticate there for cluster affinity.
	ControlRedirect uint8 = 0x23

	// ControlGatewayError rejects an exchange and carries the reason in the body.
	// Reasons include missing admission, an unknown route, an exhausted quota or an
	// unavailable backend. The rejection applies to the current stream.
	ControlGatewayError uint8 = 0xF0
)

type (
	// FrameType identifies an OPEN or DATA frame.
	FrameType uint8

	// DestKind identifies the destination declared by an OPEN frame.
	DestKind uint8

	// Flags holds the flag bits in a frame header.
	Flags uint8

	// ResponseMode specifies the response expected by the initiator.
	ResponseMode uint8

	// Header holds the decoded frame header. A DATA header carries only Type, Flags
	// and BodyLen on the wire. Its remaining fields have their zero values.
	Header struct {
		Type     FrameType    `json:"type"`
		Flags    Flags        `json:"flags"`
		BodyLen  uint16       `json:"body_len"`
		DestKind DestKind     `json:"dest_kind"`
		Response ResponseMode `json:"response_mode"`
		Group    uint8        `json:"group"`
		RouteKey uint8        `json:"route_key"`
	}

	// Frame holds one lyune/2 header and its raw body bytes.
	Frame struct {
		Header Header `json:"header"`
		Body   []byte `json:"-"`
	}
)

// IsEOF reports whether FlagEOF is set.
func (f Flags) IsEOF() bool { return f&FlagEOF != 0 }

var (
	// ErrUnknownFrameType indicates an unrecognized frame type.
	ErrUnknownFrameType = errors.New("unknown frame type")
	// ErrUnknownDestKind indicates an unrecognized destination in an OPEN frame.
	ErrUnknownDestKind = errors.New("unknown destination kind")
	// ErrUnknownResponse indicates an unrecognized response mode in an OPEN frame.
	ErrUnknownResponse = errors.New("unknown response mode")
	// ErrReservedBits indicates a reserved flag bit or an OPEN-only flag on a DATA
	// frame.
	ErrReservedBits = errors.New("reserved bits are set")
	// ErrBodyTooLarge indicates that a frame body exceeds MaxBodySize.
	ErrBodyTooLarge = errors.New("frame body exceeds uint16")
)

// NewOpen constructs the opening frame of an exchange. It validates dest, response and
// the body length. Clients can address DestService or DestGateway.
//
// For a service, group and routeKey select the route. For a gateway control, set group
// to zero and routeKey to the control code. Set response to ResponseRequired or
// ResponseNone. Set FlagEOF for a single-frame message and leave it clear when DATA
// frames follow. The body can contain up to MaxBodySize bytes.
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

// NewData constructs a continuation frame with up to MaxBodySize bytes of body data.
// Set FlagEOF on the final chunk.
func NewData(flags Flags, body []byte) (*Frame, error) {
	if len(body) > MaxBodySize {
		return nil, ErrBodyTooLarge
	}
	return &Frame{Header: Header{Type: FrameData, Flags: flags, BodyLen: uint16(len(body))}, Body: body}, nil
}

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
	if header.Flags&^knownFlags != 0 || (header.Type == FrameData && header.Flags&FlagReport != 0) {
		return nil, ErrReservedBits
	}

	switch header.Type {
	case FrameOpen:
		var suffix [OpenHeaderSize - DataHeaderSize]byte
		if err := readRemainder(r, suffix[:]); err != nil {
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
	if err := readRemainder(r, body); err != nil {
		return nil, err
	}
	return &Frame{Header: header, Body: body}, nil
}

// MarshalFrame validates the frame and encodes its header and body in one contiguous
// byte slice.
func MarshalFrame(frame *Frame) ([]byte, error) {
	if len(frame.Body) > MaxBodySize {
		return nil, ErrBodyTooLarge
	}
	if frame.Header.Flags&^knownFlags != 0 || (frame.Header.Type == FrameData && frame.Header.Flags&FlagReport != 0) {
		return nil, ErrReservedBits
	}

	headerSize := DataHeaderSize
	if frame.Header.Type == FrameOpen {
		headerSize = OpenHeaderSize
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

func readRemainder(r io.Reader, buf []byte) error {
	_, err := io.ReadFull(r, buf)
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}
