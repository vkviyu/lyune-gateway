package client

import (
	"context"
	"crypto/tls"
	"net"
	"net/netip"
	"strconv"

	"github.com/quic-go/quic-go"
)

// Resolve inside the attempt budget. Prefer IPv4 for a dual-stack hostname,
// as with net.ResolveUDPAddr, but preserve explicit IPv6 addresses and zones.
func resolveUDP(ctx context.Context, address string) (*net.UDPAddr, string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, "", err
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || host == "" {
		return nil, "", &net.AddrError{Err: "expected host:port", Addr: address}
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		addrs, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, "", err
		}
		if len(addrs) == 0 {
			return nil, "", &net.DNSError{Err: "no addresses", Name: host, IsNotFound: true}
		}
		ip = addrs[0]
		for _, candidate := range addrs {
			if candidate.Unmap().Is4() {
				ip = candidate
				break
			}
		}
	}
	return net.UDPAddrFromAddrPort(netip.AddrPortFrom(ip.Unmap(), uint16(n))), host, nil
}

// Bind in the destination's family. On Darwin a dual-stack wildcard socket
// can otherwise share a port with an unrelated IPv4 listener.
func dialQUIC(ctx context.Context, address string, tlsConfig *tls.Config, config *quic.Config) (*quic.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	remote, host, err := resolveUDP(ctx, address)
	if err != nil {
		return nil, err
	}
	if tlsConfig.ServerName == "" {
		tlsConfig.ServerName = host
	}
	network := "udp6"
	if remote.IP.To4() != nil {
		network = "udp4"
	}
	socket, err := net.ListenUDP(network, nil)
	if err != nil {
		return nil, err
	}
	conn, err := quic.Dial(ctx, socket, remote, tlsConfig, config)
	if err != nil {
		_ = socket.Close()
		return nil, err
	}
	context.AfterFunc(conn.Context(), func() { _ = socket.Close() })
	return conn, nil
}
