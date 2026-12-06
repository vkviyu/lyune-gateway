// Package backend accepts lyune/2 exchanges initiated by a Gateway.
package backend

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

type Config struct {
	Addr string
	TLS  *tls.Config
}

// Handler owns one exchange until it returns. Different exchanges run concurrently.
type Handler func(context.Context, *Exchange) error

// Serve accepts Gateway connections until ctx is canceled, then waits for all handlers.
func Serve(ctx context.Context, cfg Config, handler Handler) error {
	if cfg.TLS == nil || handler == nil {
		return errors.New("backend requires TLS and a handler")
	}
	tlsConfig := cfg.TLS.Clone()
	tlsConfig.NextProtos = []string{protocol.ALPN}
	tlsConfig.MinVersion = tls.VersionTLS13
	listener, err := quic.ListenAddr(cfg.Addr, tlsConfig, &quic.Config{
		MaxIdleTimeout: 2 * time.Minute, KeepAlivePeriod: 15 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.Addr, err)
	}
	log.Printf("QUIC server listening on %s", listener.Addr())

	ctx, cancel := context.WithCancel(ctx)
	var conns sync.WaitGroup
	defer func() {
		cancel()
		listener.Close()
		conns.Wait()
	}()
	for {
		conn, err := listener.Accept(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		conns.Add(1)
		go func() {
			defer conns.Done()
			ServeConn(ctx, conn, handler)
		}()
	}
}

// ServeConn takes ownership of an accepted Gateway connection and blocks until it
// closes or parent is canceled. It waits for all handlers before returning.
func ServeConn(parent context.Context, conn *quic.Conn, handler Handler) {
	ctx, cancel := context.WithCancel(conn.Context())
	stop := context.AfterFunc(parent, cancel)
	var streams sync.WaitGroup
	defer func() {
		stop()
		cancel()
		conn.CloseWithError(0, "backend closed")
		streams.Wait()
	}()
	peer := &Peer{conn: conn}
	for {
		stream, err := conn.AcceptStream(ctx)
		if err != nil {
			return
		}
		streams.Add(1)
		go func() {
			defer streams.Done()
			serveStream(ctx, peer, stream, handler)
		}()
	}
}

// Peer is the Gateway connection on which the request arrived.
type Peer struct{ conn *quic.Conn }

func (p *Peer) RemoteAddr() string { return p.conn.RemoteAddr().String() }

// Push sends one no-response .peer OPEN. Success means it was written to the
// Gateway connection. Individual client delivery is asynchronous.
func (p *Peer) Push(ctx context.Context, targets []uint64, payload []byte) error {
	body, err := protocol.BuildTargetList(targets, payload)
	if err != nil {
		return err
	}
	frame, err := protocol.NewOpen(protocol.DestPeer, 0, 0, protocol.ResponseNone, protocol.FlagEOF, body)
	if err != nil {
		return err
	}
	stream, err := p.conn.OpenStreamSync(ctx)
	if err != nil {
		return err
	}
	defer stream.CancelRead(0)
	cancelWrite := context.AfterFunc(ctx, func() { stream.CancelWrite(1) })
	defer cancelWrite()
	if err := protocol.WriteFrame(stream, frame); err != nil {
		stream.CancelWrite(1)
		return err
	}
	if !cancelWrite() {
		return ctx.Err()
	}
	return stream.Close()
}
