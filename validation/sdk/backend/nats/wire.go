package natsbackend

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

const (
	tokenBytes   = 16
	tokenLength  = tokenBytes * 2
	handleLength = 16
)

func token() string {
	var b [tokenBytes]byte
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

// A connection is safe to expose via Peer.RemoteAddr. The route capability
// stays private to this adapter and is only used for scoped push subjects.
type gatewayAddress struct {
	connection string
	route      string
}

// Parse <prefix>.gw.<session>.<route>.r.<handle> before deriving any subject.
// Prefixes may themselves contain dots.
func parseGatewayAddress(prefix, reply string) (gatewayAddress, bool) {
	gateway := prefix + ".gw."
	tail, ok := strings.CutPrefix(reply, gateway)
	if !ok {
		return gatewayAddress{}, false
	}
	session, tail, ok := strings.Cut(tail, ".")
	if !ok || !lowerHex(session, tokenLength) {
		return gatewayAddress{}, false
	}
	route, handle, ok := strings.Cut(tail, ".r.")
	if !ok || !lowerHex(route, tokenLength) || !lowerHex(handle, handleLength) {
		return gatewayAddress{}, false
	}
	return gatewayAddress{connection: gateway + session, route: route}, true
}

func (a gatewayAddress) push(id string) string {
	return a.connection + "." + a.route + ".p." + id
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
