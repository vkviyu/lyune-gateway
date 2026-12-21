// Package wss implements the Lyune WebSocket binding. Business frame parsing
// and admission stay in sdk/client, shared with the QUIC adapter.
package wss

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

// Endpoint is validated before either leg of an automatic dial starts.
type Endpoint struct {
	URL        string
	ServerName string
	headers    http.Header
}

func parseAuthority(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery ||
		strings.Contains(raw, "#") || strings.HasSuffix(u.Host, ":") || strings.ContainsAny(raw, "\r\n\t ") {
		return nil, errors.New("invalid URL authority")
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.ParseUint(p, 10, 16); err != nil || n == 0 {
			return nil, errors.New("invalid URL port")
		}
	}
	return u, nil
}

// The TCP destination can be an IP. Use the same DNS identity for Host,
// certificate verification and SNI, including when selecting a named realm.
func ParseEndpoint(raw, origin, serverName string) (Endpoint, error) {
	u, err := parseAuthority(raw)
	if err != nil || u.Scheme != "wss" || (u.Path != "" && u.Path != "/" && u.Path != protocol.WSSPath) || u.RawPath != "" {
		return Endpoint{}, errors.New("expected wss://host[:port]/lyune/v2")
	}
	u.Path = protocol.WSSPath
	if serverName == "" {
		serverName = u.Hostname()
	}
	// TLS omits SNI for IP literals, and the gateway rejects a missing SNI.
	// Use the same name as crypto/tls when the DNS name ends in a dot.
	serverName = strings.TrimSuffix(serverName, ".")
	if serverName == "" || net.ParseIP(serverName) != nil || strings.ContainsAny(serverName, " \t\n\r/@?#:[]%\\") {
		return Endpoint{}, errors.New("WSS requires a DNS ServerName for TLS SNI; set ServerName when dialing an IP")
	}
	host := serverName
	if u.Port() != "" {
		host = net.JoinHostPort(serverName, u.Port())
	}
	headers := http.Header{"Host": {host}}
	if origin != "" {
		o, err := parseAuthority(origin)
		if err != nil || o.Path != "" || o.Scheme == "" {
			return Endpoint{}, errors.New("invalid WebSocket Origin")
		}
		headers.Set("Origin", origin)
	}
	return Endpoint{URL: u.String(), ServerName: serverName, headers: headers}, nil
}

var ErrSubprotocol = errors.New("gateway did not negotiate lyune.v2")

// Dial uses the caller's context through TCP, TLS and HTTP Upgrade, then
// detaches the socket so canceling the dial cannot close an active client.
func (e Endpoint) Dial(ctx context.Context, conf *tls.Config, limits Config) (*Conn, error) {
	conf = conf.Clone()
	conf.ServerName = e.ServerName
	conf.NextProtos = []string{"http/1.1"}
	var unhook func() bool
	d := websocket.Dialer{
		TLSClientConfig: conf,
		Subprotocols:    []string{protocol.WSSSubprotocol},
		NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			socket, err := new(net.Dialer).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			// Interrupt a stalled Upgrade even when the parent has no deadline.
			unhook = context.AfterFunc(ctx, func() { _ = socket.Close() })
			return socket, nil
		},
	}
	ws, resp, err := d.DialContext(ctx, e.URL, e.headers)
	if unhook != nil {
		unhook()
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if ctx.Err() != nil {
		if ws != nil {
			_ = ws.Close()
		}
		return nil, ctx.Err()
	}
	if err != nil {
		if resp != nil {
			return nil, fmt.Errorf("WSS Upgrade HTTP %d: %w", resp.StatusCode, err)
		}
		return nil, fmt.Errorf("WSS handshake: %w", err)
	}
	if ws.Subprotocol() != protocol.WSSSubprotocol || len(resp.Header.Values("Sec-WebSocket-Protocol")) != 1 {
		_ = ws.Close()
		return nil, ErrSubprotocol
	}
	return newConn(ws, limits), nil
}
