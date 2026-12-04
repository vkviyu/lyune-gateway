// Package wire 实现 Lyune Gateway 应用层线格式协议（ALPN "lyune/2"）的无状态帧编解码。
//
// 本包仅依赖标准库 io，不绑定任何底层网络传输。一条 QUIC 双向流（或等价逻辑流）对应一次完整交换：
//   - 首帧必须是 FrameOpen（8 字节帧头），声明目的地类型、响应模式及路由键；
//   - 后续分片使用 FrameData（4 字节帧头），沿用首帧定型的目的地；
//   - 携带 FlagEOF 的帧表示该发送方向的应用层结束标记。
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	// ALPN 是客户端与 Lyune Gateway 建立 TLS 1.3 / QUIC 连接时协商的协议标识。
	ALPN = "lyune/2"

	// MaxBodySize 是单个协议帧允许携带的最大负载字节数（65535 字节，受限于 uint16 长度字段）。
	// 超过该长度的业务载荷应拆分为 1 个 FrameOpen 加若干个 FrameData 顺序发送。
	MaxBodySize = 1<<16 - 1

	// FlagEOF 标记当前帧是本方向交换的最后一帧。
	FlagEOF Flags = 1 << 0
	// FlagReport 仅允许出现在 FrameOpen 上，用于请求网关回报投递诊断信息；在 FrameData 上置位属于协议违规。
	FlagReport Flags = 1 << 1
	knownFlags       = FlagEOF | FlagReport | Flags(1<<2)

	// FrameOpen 是一次流交换的首帧类型（8 字节定长头），负责声明路由目的地与响应模式。
	FrameOpen FrameType = 0x00
	// FrameData 是同一次流交换的后续数据帧类型（4 字节定长头），仅携带标志位与负载长度。
	FrameData FrameType = 0x01

	// DestGateway 表示帧的目标是网关控制面自身；此时 Header.RouteKey 解释为 Control* 控制码。
	DestGateway DestKind = 0x00
	// DestService 表示帧的目标是后端业务服务；由 (Group, RouteKey) 在网关路由表中寻址。
	DestService DestKind = 0x01
	// DestPeer 表示服务端经网关向指定客户端集合主动推送（客户端无权发起该目的地）。
	DestPeer DestKind = 0x02
	// DestMulticast 表示服务端经网关向组播组投递（客户端无权直接发起该目的地）。
	DestMulticast DestKind = 0x03

	// ResponseRequired 声明发起方需要接收一个或多个响应帧（末帧带 FlagEOF）。
	ResponseRequired ResponseMode = 0x00
	// ResponseNone 声明发起方不需要应用层响应负载；网关完成准入与转发后仅以空 FIN 正常结束返回方向，
	// 若发生路由缺失、未认证或配额拒绝等网关侧失败，仍会返回 ControlGatewayError 控制帧。
	ResponseNone ResponseMode = 0x01

	// ControlHeartbeat 是客户端发往网关的心跳请求控制码（DestGateway）。
	ControlHeartbeat uint8 = 0x00
	// ControlHeartbeatAck 是网关对心跳请求的控制响应码（DestGateway）。
	ControlHeartbeatAck uint8 = 0x01
	// ControlPing 是用于连接探活与往返延迟测量的 Ping 控制码（DestGateway），网关原样回显 Body。
	ControlPing uint8 = 0x02
	// ControlPong 是网关对 ControlPing 的响应控制码（DestGateway）。
	ControlPong uint8 = 0x03

	// ControlAuthRequest 是客户端发起连接准入认证的控制码（DestGateway），Body 为业务自定义的认证凭据字节。
	ControlAuthRequest uint8 = 0x10
	// ControlAuthSuccess 是网关准入认证通过的响应控制码，Body 可由 ParseAuthGrant 解析。
	ControlAuthSuccess uint8 = 0x11
	// ControlAuthFailure 是网关拒绝准入认证的响应控制码，Body 为可读拒绝原因。
	ControlAuthFailure uint8 = 0x12

	// ControlKickOff 是网关通知客户端被踢下线的控制码，Body 携带下线原因。
	ControlKickOff uint8 = 0x20
	// ControlDisconnect 是客户端主动通知网关优雅断开连接的控制码（需配合 ResponseNone）。
	ControlDisconnect uint8 = 0x21
	// ControlForceClose 是网关在异常状态下强制关闭连接前下发的控制码。
	ControlForceClose uint8 = 0x22
	// ControlRedirect 是集群亲和重定向控制码，指示客户端改连目标网关节点并重新认证。
	ControlRedirect uint8 = 0x23

	// ControlGatewayError 是网关返回的流级业务/路由拒绝控制码（如未认证、路由不存在、配额满、后端不可用），
	// Body 携带具体错误描述，仅终止当前流而不关闭整条底层连接。
	ControlGatewayError uint8 = 0xF0
)

type (
	// FrameType 表示协议帧类型（FrameOpen 或 FrameData）。
	FrameType uint8

	// DestKind 表示 FrameOpen 声明的投递目的地类别。
	DestKind uint8

	// Flags 表示协议帧头中的按位标志集合。
	Flags uint8

	// ResponseMode 表示交换发起方期望的对端响应模式。
	ResponseMode uint8

	// Header 表示解码后的协议帧头。
	// 当 Type 为 FrameData 时，仅 Type、Flags、BodyLen 三个字段出现在线格式中，其余字段为零值。
	Header struct {
		Type     FrameType    `json:"type"`
		Flags    Flags        `json:"flags"`
		BodyLen  uint16       `json:"body_len"`
		DestKind DestKind     `json:"dest_kind"`
		Response ResponseMode `json:"response_mode"`
		Group    uint8        `json:"group"`
		RouteKey uint8        `json:"route_key"`
	}

	// Frame 表示一帧完整的 lyune/2 协议消息（帧头 + 原始负载字节）。
	Frame struct {
		Header Header `json:"header"`
		Body   []byte `json:"-"`
	}
)

// IsEOF 判断当前帧是否携带应用层流结束标志 FlagEOF。
func (f Flags) IsEOF() bool { return f&FlagEOF != 0 }

var (
	// ErrUnknownFrameType 表示遇到未定义的帧类型字节。
	ErrUnknownFrameType = errors.New("unknown frame type")
	// ErrUnknownDestKind 表示 FrameOpen 中包含未定义的目的地枚举值。
	ErrUnknownDestKind = errors.New("unknown destination kind")
	// ErrUnknownResponse 表示 FrameOpen 中包含未定义的响应模式枚举值。
	ErrUnknownResponse = errors.New("unknown response mode")
	// ErrReservedBits 表示帧头保留位非 0，或在 FrameData 上非法设置了仅限首帧使用的标志位。
	ErrReservedBits = errors.New("reserved bits are set")
	// ErrBodyTooLarge 表示单帧 Body 长度超过 MaxBodySize（65535 字节）。
	ErrBodyTooLarge = errors.New("frame body exceeds uint16")
)

// NewOpen 校验参数并构造一帧携带路由元数据的首帧（FrameOpen）。
//
// 参数说明：
//   - dest: 目的地类别（客户端主动发起通常为 DestGateway 或 DestService）；
//   - group: 服务分组号（dest 为 DestGateway 时传 0）；
//   - routeKey: 组内路由号，或 dest 为 DestGateway 时的 Control* 控制码；
//   - response: 期望响应模式（ResponseRequired 或 ResponseNone）；
//   - flags: 帧标志（单帧一次性请求直接传 FlagEOF；多帧流首帧传 0）；
//   - body: 首帧负载字节，长度不得超过 MaxBodySize。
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

// NewData 构造同一次交换的后续数据分片帧（FrameData）。
// 最后一个分片应当在 flags 中包含 FlagEOF；body 长度不得超过 MaxBodySize。
func NewData(flags Flags, body []byte) (*Frame, error) {
	if len(body) > MaxBodySize {
		return nil, ErrBodyTooLarge
	}
	return &Frame{Header: Header{Type: FrameData, Flags: flags, BodyLen: uint16(len(body))}, Body: body}, nil
}

// ReadFrame 从字节流 r 中阻塞读取并严格校验一帧完整的 lyune/2 帧。
//
// 若在读取首字节前遇到流正常结束，返回 io.EOF；若在帧头或帧体中途截断，返回 io.ErrUnexpectedEOF。
// 遇到未知枚举或保留位非 0 时立即返回对应协议错误，调用方不应在同一字节流上继续尝试重同步。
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

// MarshalFrame 校验 frame 的合法性并将其序列化为单块连续的线格式字节切片。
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

// WriteFrame 校验并将 frame 完整写入 w；内部自动处理部分写入（short write）直到全部字节落入底层流。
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

// ParseAuthGrant 解析 ControlAuthSuccess（0x11）响应帧的 Body：
// 前 8 字节为大端 uint64 的客户端准入标识 destID，紧随 4 字节为大端 uint32 的准入有效期秒数 ttlSeconds，
// 剩余字节 opaque 为后端认证服务透传给客户端的不透明业务会话载荷（如业务 token、用户信息等）。
func ParseAuthGrant(body []byte) (destID uint64, ttlSeconds uint32, opaque []byte, err error) {
	if len(body) < 12 {
		return 0, 0, nil, io.ErrUnexpectedEOF
	}
	return binary.BigEndian.Uint64(body[0:8]), binary.BigEndian.Uint32(body[8:12]), body[12:], nil
}

// ParseTargetList 解析 DestPeer（0x02）推送帧的 Body：
// 前 2 字节为大端 uint16 的目标数量 N，随后是 N 个 8 字节大端 uint64 目标标识，
// 紧接其后的 payload 为后端下发的原始业务推送字节。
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
