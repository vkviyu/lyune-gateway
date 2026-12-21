package sequence

import (
	"io"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Copy preserves frame boundaries at the writer. A sink must accept a complete
// chunk, including when the sender chose a very small chunk size.
func Copy(dst io.Writer, next func() ([]byte, error)) (int64, error) {
	var total int64
	for {
		chunk, err := next()
		if err == io.EOF {
			return total, nil
		}
		if err != nil {
			return total, err
		}
		if len(chunk) == 0 {
			continue
		}
		n, err := dst.Write(chunk)
		total += int64(n)
		if err != nil {
			return total, err
		}
		if n != len(chunk) {
			return total, io.ErrShortWrite
		}
	}
}

// Collect returns a complete message or an error. Never expose a truncated
// prefix as a successful response. Each input chunk belongs to the caller.
func Collect(next func() ([]byte, error), limit int) ([]byte, error) {
	var body []byte
	for {
		chunk, err := next()
		if err == io.EOF {
			return body, nil
		}
		if err != nil {
			return nil, err
		}
		if len(chunk) > limit-len(body) {
			return nil, protocol.ErrMessageTooLarge
		}
		if body == nil {
			body = chunk
		} else {
			body = append(body, chunk...)
		}
	}
}

// SendFrom emits data as it arrives without a blocking read-ahead. Readers
// that signal EOF separately produce an empty final frame. The callback must
// consume each chunk synchronously because the next read reuses its storage.
func SendFrom(src io.Reader, send func([]byte, bool) error) error {
	buf := make([]byte, 32<<10)
	empty := 0
	for {
		n, err := src.Read(buf)
		if n < 0 || n > len(buf) {
			return io.ErrShortBuffer
		}
		if n > 0 || err == io.EOF {
			if writeErr := send(buf[:n], err == io.EOF); writeErr != nil {
				return writeErr
			}
			empty = 0
		} else if err == nil {
			empty++
			if empty >= 100 {
				return io.ErrNoProgress
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
