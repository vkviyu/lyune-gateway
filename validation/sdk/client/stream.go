package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// RequestStream 抽象一条支持独立读写半关闭与流级取消的双向 QUIC 流（*quic.Stream 自然满足该接口）。
// 公开该接口既允许高级调用方在自定义流上复用协议交换原语，也便于单元测试注入确定性的流级故障与半关闭竞态。
type RequestStream interface {
	io.ReadWriteCloser
	Context() context.Context
	StreamID() quic.StreamID
	SetDeadline(time.Time) error
	CancelRead(quic.StreamErrorCode)
	CancelWrite(quic.StreamErrorCode)
}

// RemoteStreamError 判断 err 是否由对端下发的流级取消信号（如 QUIC STOP_SENDING 或 RESET_STREAM）引起。
//
// 在双向流半关闭场景下，后端或网关可能在已经生成完整响应的同时通过 STOP_SENDING 要求客户端停止继续上传；
// 此时写侧返回该类远端流错误属于合法的提前停写通知，客户端必须继续读取返回方向而不能直接放弃响应。
func RemoteStreamError(err error) bool {
	var streamErr *quic.StreamError
	return errors.As(err, &streamErr) && streamErr.Remote
}

// FinishUpload 正常结束双向流的客户端发送方向（发送 QUIC FIN），同时兼容对端提前发送 STOP_SENDING 的竞态。
//
// quic-go 在发送端已被远端 STOP_SENDING 取消时，Close() 可能返回未包装的文本错误，而真实的远端 *quic.StreamError
// 保存在 stream.Context() 的取消原因中；本函数统一识别这两种情况并将其视为上行已安全收尾，从而保留下行响应读取。
// 若错误源于本地取消或整条连接断开，则原样返回错误。
func FinishUpload(stream RequestStream) error {
	err := stream.Close()
	if err != nil && (RemoteStreamError(err) || RemoteStreamError(context.Cause(stream.Context()))) {
		return nil
	}
	return err
}

// ExchangeOnStream 在指定双向流 stream 上执行一次“单帧请求 → 单帧响应”交换。
//
// 函数会同步 ctx 的截止时间到 stream，写入 request 并调用 FinishUpload 半关闭写方向，
// 随后读取并返回携带 FlagEOF 的响应首帧；若对端返回未带 FlagEOF 的分片首帧，将主动 CancelRead 并返回错误。
func ExchangeOnStream(ctx context.Context, stream RequestStream, request *protocol.Frame) (*protocol.Frame, error) {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	if err := protocol.WriteFrame(stream, request); err != nil && !RemoteStreamError(err) {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return nil, fmt.Errorf("write request: %w", err)
	}
	if err := FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return nil, fmt.Errorf("finish request: %w", err)
	}
	response, err := protocol.ReadFrame(stream)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}
	if !response.Header.Flags.IsEOF() {
		stream.CancelRead(1)
		return nil, errors.New("one-shot response did not carry EOF")
	}
	return response, nil
}

// ExchangeStreamBody 在双向流 stream 上发送 request、安全半关闭上行方向，
// 并将对端返回的 FrameOpen + 0..N 个 FrameData 响应帧序列完整重组至遇到 FlagEOF 为止。
//
// 返回首个 FrameOpen 的帧头（用于调用方判断目的地或网关控制码）与拼接后的完整负载字节。
// 在写请求或半关闭期间遇到远端 STOP_SENDING 时，仍会继续读取对端已发出的业务响应。
func ExchangeStreamBody(ctx context.Context, stream RequestStream, request *protocol.Frame) (protocol.Header, []byte, error) {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	if err := protocol.WriteFrame(stream, request); err != nil && !RemoteStreamError(err) {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return protocol.Header{}, nil, fmt.Errorf("write request: %w", err)
	}
	if err := FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return protocol.Header{}, nil, fmt.Errorf("finish request: %w", err)
	}

	first, err := protocol.ReadFrame(stream)
	if err != nil {
		return protocol.Header{}, nil, fmt.Errorf("read response: %w", err)
	}
	if first.Header.Type != protocol.FrameOpen {
		stream.CancelRead(1)
		return protocol.Header{}, nil, errors.New("response stream did not begin with OPEN")
	}
	if first.Header.Flags.IsEOF() {
		return first.Header, first.Body, nil
	}

	assembled := append([]byte(nil), first.Body...)
	for {
		chunk, err := protocol.ReadFrame(stream)
		if err != nil {
			stream.CancelRead(1)
			return protocol.Header{}, nil, fmt.Errorf("read response continuation: %w", err)
		}
		if chunk.Header.Type != protocol.FrameData {
			stream.CancelRead(1)
			return protocol.Header{}, nil, errors.New("unexpected non-DATA continuation frame")
		}
		assembled = append(assembled, chunk.Body...)
		if chunk.Header.Flags.IsEOF() {
			return first.Header, assembled, nil
		}
	}
}

// SendNoResponseOnStream 在双向流 stream 上发送一帧 ResponseNone 请求并等待对端返回空 FIN 确认。
//
// 若对端直接关闭返回方向（io.EOF），表示网关已接纳请求并返回 nil；
// 若网关返回 ControlGatewayError（0xF0）拒绝帧，则解析并返回 *GatewayError；
// 若意外收到普通应用帧则视为协议异常返回错误。
func SendNoResponseOnStream(ctx context.Context, stream RequestStream, request *protocol.Frame) error {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	if err := protocol.WriteFrame(stream, request); err != nil && !RemoteStreamError(err) {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return fmt.Errorf("write no-response request: %w", err)
	}
	if err := FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return fmt.Errorf("finish no-response request: %w", err)
	}
	response, err := protocol.ReadFrame(stream)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("finish no-response exchange: %w", err)
	}
	if response.Header.DestKind == protocol.DestGateway && response.Header.RouteKey == protocol.ControlGatewayError {
		return &GatewayError{Reason: string(response.Body)}
	}
	return errors.New("no-response exchange unexpectedly returned an application frame")
}
