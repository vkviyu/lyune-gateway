package client

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/vkviyu/lyune-gateway/validation/sdk/internal/jsonbody"
)

// RequestJSON encodes request as JSON, calls Request and decodes the entire
// response into T. The input and response follow encoding/json conventions.
// Request limits, cancellation and gateway errors are unchanged. On error
// the result is the zero value of T.
func (c *Client) RequestJSON[T any](ctx context.Context, group, routeKey uint8, request any) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	body, err := json.Marshal(request)
	if err != nil {
		return zero, fmt.Errorf("encode JSON request: %w", err)
	}
	reply, err := c.Request(ctx, group, routeKey, body)
	if err != nil {
		return zero, err
	}
	return jsonbody.Decode[T](reply)
}

// DecodeJSON decodes only the application payload of a complete push.
// The destination and targets remain available on p.
func (p Push) DecodeJSON[T any]() (T, error) {
	return jsonbody.Decode[T](p.Payload)
}
