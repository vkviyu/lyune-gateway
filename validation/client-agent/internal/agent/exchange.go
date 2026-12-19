package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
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
