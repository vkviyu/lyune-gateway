package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

type ExchangeRequest struct {
	Kind            string   `json:"kind"`
	Group           uint8    `json:"group"`
	RouteKey        uint8    `json:"route_key"`
	Chunks          []string `json:"chunks"`
	DelayMS         int      `json:"delay_ms"`
	ReadDelayMS     int      `json:"read_delay_ms"`
	TimeoutMS       int      `json:"timeout_ms"`
	Parallel        int      `json:"parallel"`
	ResponseMode    string   `json:"response_mode"`
	ResetInputAfter int      `json:"reset_input_after,omitempty"`
	StopResponse    bool     `json:"stop_response,omitempty"`
}

type ObservedFrame struct {
	Type         string `json:"type"`
	Flags        uint8  `json:"flags"`
	EOF          bool   `json:"eof"`
	DestKind     uint8  `json:"dest_kind,omitempty"`
	Group        uint8  `json:"group,omitempty"`
	RouteKey     uint8  `json:"route_key,omitempty"`
	ResponseMode uint8  `json:"response_mode,omitempty"`
	Body         string `json:"body"`
	ObservedMS   int64  `json:"observed_ms"`
}

type ExchangeResult struct {
	StreamID       uint64          `json:"stream_id"`
	RequestFrames  []ObservedFrame `json:"request_frames"`
	ResponseFrames []ObservedFrame `json:"response_frames"`
	RequestFinMS   int64           `json:"request_fin_ms"`
	DurationMS     int64           `json:"duration_ms"`
	Error          string          `json:"error,omitempty"`
	Termination    string          `json:"termination,omitempty"`
}

type ExchangeResponse struct {
	Results  []ExchangeResult `json:"results"`
	Passed   int              `json:"passed"`
	Failed   int              `json:"failed"`
	Parallel int              `json:"parallel"`
}

func PrepareExchangeRequest(request *ExchangeRequest) error {
	if len(request.Chunks) == 0 {
		request.Chunks = []string{"hello through lyune"}
	}
	if request.TimeoutMS <= 0 {
		request.TimeoutMS = 10_000
	}
	if request.DelayMS < 0 || request.ReadDelayMS < 0 || request.ReadDelayMS > 60_000 || request.TimeoutMS > 180_000 {
		return errors.New("delays must be non-negative, read_delay_ms at most 60000, and timeout_ms at most 180000")
	}
	if request.Parallel <= 0 {
		request.Parallel = 1
	}
	if request.Parallel > 128 {
		return errors.New("parallel must be at most 128")
	}
	if request.ResponseMode == "" {
		request.ResponseMode = "required"
	}
	if request.ResponseMode != "required" && request.ResponseMode != "none" {
		return errors.New("response_mode must be required or none")
	}
	if request.ResetInputAfter < 0 || request.ResetInputAfter >= len(request.Chunks) {
		return errors.New("reset_input_after must be zero or stop before the final chunk")
	}
	if request.ResetInputAfter > 0 && request.StopResponse {
		return errors.New("reset_input_after and stop_response are mutually exclusive")
	}
	return nil
}

func RunExchanges(ctx context.Context, conn *quic.Conn, request ExchangeRequest) ExchangeResponse {
	results := make([]ExchangeResult, request.Parallel)
	var wait sync.WaitGroup
	for index := range results {
		wait.Add(1)
		go func() {
			defer wait.Done()
			results[index] = RunExchange(ctx, conn, request)
		}()
	}
	wait.Wait()

	response := ExchangeResponse{Results: results, Parallel: request.Parallel}
	for _, result := range results {
		if result.Error == "" {
			response.Passed++
		} else {
			response.Failed++
		}
	}
	return response
}

func RunExchange(parent context.Context, conn *quic.Conn, request ExchangeRequest) ExchangeResult {
	started := time.Now()
	ctx, cancel := context.WithTimeout(parent, time.Duration(request.TimeoutMS)*time.Millisecond)
	defer cancel()
	if request.Kind == "uni" {
		stream, err := conn.OpenUniStreamSync(ctx)
		if err != nil {
			return ExchangeResult{
				DurationMS:  time.Since(started).Milliseconds(),
				Termination: "unidirectional_stream_refused",
			}
		}
		stream.CancelWrite(0x103)
		return ExchangeResult{
			StreamID:   uint64(stream.StreamID()),
			DurationMS: time.Since(started).Milliseconds(),
			Error:      "Gateway advertised an unsupported unidirectional stream credit",
		}
	}

	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return ExchangeResult{Error: fmt.Sprintf("open stream: %v", err)}
	}
	return exchangeOnStream(ctx, stream, request, started)
}

func exchangeOnStream(ctx context.Context, stream client.RequestStream, request ExchangeRequest, started time.Time) ExchangeResult {
	deadline, _ := ctx.Deadline()
	_ = stream.SetDeadline(deadline)
	result := ExchangeResult{StreamID: uint64(stream.StreamID())}
	if request.StopResponse {
		stream.CancelRead(0x102)
	}

	type readResult struct {
		frames []ObservedFrame
		err    error
	}
	readDone := make(chan readResult, 1)
	if !request.StopResponse {
		go func() {
			if request.ReadDelayMS > 0 {
				select {
				case <-ctx.Done():
					readDone <- readResult{err: ctx.Err()}
					return
				case <-time.After(time.Duration(request.ReadDelayMS) * time.Millisecond):
				}
			}
			var frames []ObservedFrame
			for {
				frame, readErr := protocol.ReadFrame(stream)
				if readErr != nil {
					if readErr == io.EOF {
						readErr = nil
					}
					readDone <- readResult{frames: frames, err: readErr}
					return
				}
				frames = append(frames, observe(frame, time.Since(started)))
			}
		}()
	}

	dest := protocol.DestService
	responseMode := protocol.ResponseRequired
	if request.ResponseMode == "none" {
		responseMode = protocol.ResponseNone
	}
	group := request.Group
	routeKey := request.RouteKey
	if request.Kind == "control" {
		dest = protocol.DestGateway
		group = 0
	} else if request.Kind != "" && request.Kind != "service" {
		stream.CancelRead(1)
		stream.CancelWrite(1)
		return ExchangeResult{StreamID: result.StreamID, Error: "kind must be service or control"}
	}

upload:
	for index, chunk := range request.Chunks {
		flags := protocol.Flags(0)
		if index == len(request.Chunks)-1 {
			flags |= protocol.FlagEOF
		}
		var frame *protocol.Frame
		var err error
		if index == 0 {
			frame, err = protocol.NewOpen(dest, group, routeKey, responseMode, flags, []byte(chunk))
		} else {
			frame, err = protocol.NewData(flags, []byte(chunk))
		}
		if err != nil {
			stream.CancelRead(1)
			stream.CancelWrite(1)
			return ExchangeResult{StreamID: result.StreamID, Error: fmt.Sprintf("build frame: %v", err)}
		}
		if err := protocol.WriteFrame(stream, frame); err != nil {
			if client.RemoteStreamError(err) {
				break
			}
			stream.CancelRead(1)
			stream.CancelWrite(1)
			return ExchangeResult{StreamID: result.StreamID, Error: fmt.Sprintf("write frame: %v", err)}
		}
		result.RequestFrames = append(result.RequestFrames, observe(frame, time.Since(started)))
		if request.ResetInputAfter == index+1 {
			stream.CancelWrite(0x101)
			result.RequestFinMS = time.Since(started).Milliseconds()
			select {
			case read := <-readDone:
				result.ResponseFrames = read.frames
				if read.err == nil {
					result.Error = "reset input ended with a clean response stream"
				} else {
					result.Termination = "reset_input_confirmed"
				}
			case <-ctx.Done():
				stream.CancelRead(1)
				result.Error = fmt.Sprintf("reset input was not acknowledged: %v", ctx.Err())
			}
			result.DurationMS = time.Since(started).Milliseconds()
			return result
		}
		if request.DelayMS > 0 && index != len(request.Chunks)-1 {
			select {
			case <-ctx.Done():
				stream.CancelRead(1)
				stream.CancelWrite(1)
				return ExchangeResult{StreamID: result.StreamID, Error: ctx.Err().Error()}
			case <-time.After(time.Duration(request.DelayMS) * time.Millisecond):
			case <-stream.Context().Done():
				if client.RemoteStreamError(context.Cause(stream.Context())) {
					break upload
				}
			}
		}
	}
	result.RequestFinMS = time.Since(started).Milliseconds()
	if err := client.FinishUpload(stream); err != nil {
		stream.CancelRead(1)
		return ExchangeResult{StreamID: result.StreamID, Error: fmt.Sprintf("close request side: %v", err)}
	}
	if request.StopResponse {
		result.Termination = "stop_response_sent"
		result.DurationMS = time.Since(started).Milliseconds()
		return result
	}

	select {
	case read := <-readDone:
		result.ResponseFrames = read.frames
		if read.err != nil {
			result.Error = fmt.Sprintf("read response: %v", read.err)
		} else if len(read.frames) == 0 && responseMode == protocol.ResponseRequired {
			result.Error = "gateway returned an empty response stream"
		} else if len(read.frames) != 0 && responseMode == protocol.ResponseNone {
			result.Error = "gateway returned application frames for a no-response exchange"
		} else {
			for _, frame := range read.frames {
				if frame.Type == "OPEN" && frame.DestKind == uint8(protocol.DestGateway) && frame.RouteKey == protocol.ControlGatewayError {
					result.Error = fmt.Sprintf("gateway error: %s", frame.Body)
					break
				}
			}
		}
	case <-ctx.Done():
		stream.CancelRead(1)
		select {
		case read := <-readDone:
			result.ResponseFrames = read.frames
		case <-time.After(100 * time.Millisecond):
		}
		result.Error = fmt.Sprintf("wait response: %v", ctx.Err())
	}
	result.DurationMS = time.Since(started).Milliseconds()
	return result
}

func observe(frame *protocol.Frame, elapsed time.Duration) ObservedFrame {
	typeName := "DATA"
	if frame.Header.Type == protocol.FrameOpen {
		typeName = "OPEN"
	}
	return ObservedFrame{
		Type:         typeName,
		Flags:        uint8(frame.Header.Flags),
		EOF:          frame.Header.Flags.IsEOF(),
		DestKind:     uint8(frame.Header.DestKind),
		ResponseMode: uint8(frame.Header.Response),
		Group:        frame.Header.Group,
		RouteKey:     frame.Header.RouteKey,
		Body:         string(frame.Body),
		ObservedMS:   elapsed.Milliseconds(),
	}
}
