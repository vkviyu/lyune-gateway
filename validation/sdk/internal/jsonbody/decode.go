// Package jsonbody decodes application payloads shared by the client and backend.
package jsonbody

import (
	"encoding/json"
	"fmt"
)

// Decode never exposes partially populated fields when a later field is invalid.
func Decode[T any](data []byte) (T, error) {
	var value T
	if err := json.Unmarshal(data, &value); err != nil {
		var zero T
		return zero, fmt.Errorf("decode JSON payload: %w", err)
	}
	return value, nil
}
