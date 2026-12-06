package main

import (
	"context"
	"crypto/tls"
	"flag"
	"log"
	"os/signal"
	"syscall"

	"github.com/vkviyu/lyune-gateway/validation/reactor"
	reactorconfig "github.com/vkviyu/lyune-gateway/validation/reactor/examples/im-sqlite/config"
	"github.com/vkviyu/lyune-gateway/validation/reactor/examples/im-sqlite/im"
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func main() {
	configPath := flag.String("config", "config/reactor.json", "Reactor JSON configuration file")
	flag.Parse()

	config, err := reactorconfig.Load(*configPath)
	if err != nil {
		log.Fatalf("load config %q: %v", *configPath, err)
	}

	cert, err := tls.LoadX509KeyPair(config.CertFile, config.KeyFile)
	if err != nil {
		log.Fatalf("load TLS certificate: %v", err)
	}

	store, err := im.OpenStore(config.DatabasePath)
	if err != nil {
		log.Fatalf("open IM store: %v", err)
	}
	defer store.Close()

	app := reactor.New()
	im.NewService(store, config.EchoDelay, config.PresenceLease).Register(app)
	cfg := backend.Config{Addr: config.Listen, TLS: &tls.Config{Certificates: []tls.Certificate{cert}}}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("Lyune Reactor starting config=%s listen=%s alpn=%s db=%s", *configPath, config.Listen, protocol.ALPN, config.DatabasePath)
	if err := app.Serve(ctx, cfg); err != nil && ctx.Err() == nil {
		log.Fatalf("server: %v", err)
	}
	log.Println("Lyune Reactor stopped")
}
