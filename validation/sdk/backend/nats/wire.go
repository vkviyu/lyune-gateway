package natsbackend

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func token() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (r Route) subject(prefix string) string {
	return fmt.Sprintf("%s.req.%d.%d.%d", prefix, r.Realm, r.Group, r.RouteKey)
}

// Only service requests use the header route. Check the gateway-owned realm
// in auth/lifecycle bodies separately before dispatching control operations.
func (r Route) accepts(f *protocol.Frame) bool {
	h := f.Header
	if h.Type != protocol.FrameOpen {
		return false
	}
	switch h.DestKind {
	case protocol.DestService:
		return h.Group == r.Group && h.RouteKey == r.RouteKey
	case protocol.DestGateway:
		if !h.Flags.IsEOF() {
			return false
		}
		switch h.RouteKey {
		case protocol.ControlAuthRequest:
			realm, _, _, err := protocol.ParseAuthContext(f.Body)
			return err == nil && realm == r.Realm && h.Response == protocol.ResponseRequired
		case protocol.ControlSessionOnline, protocol.ControlSessionOffline:
			event, err := protocol.ParseSessionLifecycle(f.Body)
			return err == nil && event.Realm == r.Realm && h.Response == protocol.ResponseNone
		}
	}
	return false
}

// Validate the whole reply before deriving a publish address from it.
func gatewayBase(prefix, reply string) (string, bool) {
	tail, ok := strings.CutPrefix(reply, prefix+".gw.")
	if !ok || len(tail) != 32+1+32+3+16 {
		return "", false
	}
	parts := strings.Split(tail, ".")
	if len(parts) != 4 || !lowerHex(parts[0], 32) || !lowerHex(parts[1], 32) || parts[2] != "r" || !lowerHex(parts[3], 16) {
		return "", false
	}
	return reply[:len(reply)-19], true
}

func lowerHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
