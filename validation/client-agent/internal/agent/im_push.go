package agent

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/client"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// The validation agent deliberately owns the receive loop so a negative
// test can write in the forbidden direction on exactly one push stream.
// The SDK still decodes all peer pushes, including their target lists.
func (s *imAppSession) acceptServerStreams() {
	conn := s.cli.Conn()
	for {
		stream, err := conn.AcceptStream(conn.Context())
		if err != nil {
			return
		}
		go s.readServerStream(stream)
	}
}

func (s *imAppSession) readServerStream(stream *quic.Stream) {
	defer stream.Close()
	push, err := client.ReadPeerPush(stream)
	if err != nil {
		stream.CancelRead(1)
		if !errors.Is(err, io.EOF) {
			log.Printf("IM session %s read push: %v", s.id, err)
		}
		return
	}

	if s.writeOnNextPush.Swap(false) {
		invalid, buildErr := protocol.NewOpen(protocol.DestService, imGroup, imRoute, protocol.ResponseRequired, protocol.FlagEOF, []byte("client bytes on a Gateway-initiated stream"))
		if buildErr == nil {
			_ = protocol.WriteFrame(stream, invalid)
		}
		return
	}

	if !json.Valid(push.Payload) {
		log.Printf("IM session %s rejected malformed push JSON", s.id)
		return
	}

	s.events.publish(imEvent{
		ReceivedAt: push.ReceivedAt.Format(time.RFC3339Nano),
		Targets:    push.Targets,
		Payload:    json.RawMessage(push.Payload),
	})
}
