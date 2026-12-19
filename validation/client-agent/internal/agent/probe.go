package agent

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// A probe can deliberately delay or abort either direction. Keep this
// observation path separate from the SDK's normal application exchanges.
func exchangeOnStream(ctx context.Context, stream client.RequestStream, request ExchangeRequest, started time.Time) (result ExchangeResult) {
	result.StreamID = uint64(stream.StreamID())
	defer func() { result.DurationMS = time.Since(started).Milliseconds() }()
	deadline, _ := ctx.Deadline()
	if err := stream.SetDeadline(deadline); err != nil {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		result.Error = fmt.Sprintf("set stream deadline: %v", err)
		return result
	}
	if request.Kind != "" && request.Kind != "service" && request.Kind != "control" {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		result.Error = "kind must be service or control"
		return result
	}

	// Canceling the HTTP request must wake both a blocked upload and a
	// pending response read, even if the configured probe timeout is long.
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = stream.SetDeadline(time.Now())
		close(done)
	})
	defer func() {
		if !stop() {
			<-done
		}
		cancel()
	}()

	var reply <-chan readResult
	if request.StopResponse {
		stream.CancelRead(0x102)
	} else {
		reply = startProbeReader(ctx, stream, request.ReadDelayMS, started)
	}

	reset, err := uploadProbe(ctx, stream, request, started, &result)
	if err != nil {
		stream.CancelWrite(1)
		if reply != nil {
			stream.CancelRead(1)
			cancel()
			<-reply
		}
		result.Error = err.Error()
		return result
	}
	if request.StopResponse {
		result.Termination = "stop_response_sent"
		return result
	}

	read := <-reply
	result.ResponseFrames = read.frames
	if ctx.Err() != nil {
		if reset {
			result.Error = fmt.Sprintf("reset input was not acknowledged: %v", ctx.Err())
		} else {
			result.Error = fmt.Sprintf("wait response: %v", ctx.Err())
		}
		stream.CancelRead(1)
		return result
	}
	if reset {
		if client.RemoteStreamError(read.err) {
			result.Termination = "reset_input_confirmed"
		} else if read.err == nil {
			result.Error = "reset input ended with a clean response stream"
		} else {
			result.Error = fmt.Sprintf("reset input was not acknowledged: %v", read.err)
		}
		return result
	}
	result.Error = read.describeError(request.ResponseMode == "none")
	return result
}

func uploadProbe(ctx context.Context, stream client.RequestStream, request ExchangeRequest, started time.Time, result *ExchangeResult) (reset bool, err error) {
	for index := range request.Chunks {
		frame, err := request.frame(index)
		if err != nil {
			return false, fmt.Errorf("build frame: %w", err)
		}
		if err := protocol.WriteFrame(stream, frame); err != nil {
			if client.RemoteStreamError(err) {
				break
			}
			return false, fmt.Errorf("write frame: %w", err)
		}
		result.RequestFrames = append(result.RequestFrames, observe(frame, time.Since(started)))
		if request.ResetInputAfter == index+1 {
			stream.CancelWrite(0x101)
			result.RequestFinMS = time.Since(started).Milliseconds()
			return true, nil
		}
		if request.DelayMS > 0 && index+1 < len(request.Chunks) {
			if err := waitToUpload(ctx, stream.Context(), request.DelayMS); err != nil {
				if client.RemoteStreamError(err) {
					break
				}
				return false, err
			}
		}
	}
	result.RequestFinMS = time.Since(started).Milliseconds()
	if err := client.FinishUpload(stream); err != nil {
		return false, fmt.Errorf("close request side: %w", err)
	}
	return false, nil
}

func waitToUpload(ctx, send context.Context, delayMS int) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-send.Done():
		return context.Cause(send)
	case <-time.After(time.Duration(delayMS) * time.Millisecond):
		return nil
	}
}

func (r ExchangeRequest) frame(index int) (*protocol.Frame, error) {
	var flags protocol.Flags
	if index == len(r.Chunks)-1 {
		flags = protocol.FlagEOF
	}
	body := []byte(r.Chunks[index])
	if index > 0 {
		return protocol.NewData(flags, body)
	}
	dest, group := protocol.DestService, r.Group
	if r.Kind == "control" {
		dest, group = protocol.DestGateway, 0
	}
	mode := protocol.ResponseRequired
	if r.ResponseMode == "none" {
		mode = protocol.ResponseNone
	}
	return protocol.NewOpen(dest, group, r.RouteKey, mode, flags, body)
}

type readResult struct {
	frames []ObservedFrame
	err    error
}

func startProbeReader(ctx context.Context, stream client.RequestStream, delayMS int, started time.Time) <-chan readResult {
	done := make(chan readResult, 1)
	go func() {
		var result readResult
		defer func() { done <- result }()
		if delayMS > 0 {
			select {
			case <-ctx.Done():
				result.err = ctx.Err()
				return
			case <-time.After(time.Duration(delayMS) * time.Millisecond):
			}
		}
		for {
			frame, err := protocol.ReadFrame(stream)
			if err != nil {
				if err != io.EOF {
					result.err = err
				}
				return
			}
			result.frames = append(result.frames, observe(frame, time.Since(started)))
		}
	}()
	return done
}

func (r readResult) describeError(oneWay bool) string {
	if r.err != nil {
		return fmt.Sprintf("read response: %v", r.err)
	}
	if len(r.frames) == 0 && !oneWay {
		return "gateway returned an empty response stream"
	}
	for _, frame := range r.frames {
		if frame.Type == "OPEN" && frame.DestKind == uint8(protocol.DestGateway) && frame.RouteKey == protocol.ControlGatewayError {
			return fmt.Sprintf("gateway error: %s", frame.Body)
		}
	}
	if len(r.frames) != 0 && oneWay {
		return "gateway returned application frames for a no-response exchange"
	}
	return ""
}
