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
	"github.com/vkviyu/lyune-gateway/validation/sdk/backend/nats"
	"github.com/vkviyu/lyune-gateway/validation/sdk/protocol"
)

func main() {
	configPath := flag.String("config", "config/reactor.json", "Reactor JSON configuration file")
	flag.Parse()

	config, err := reactorconfig.Load(*configPath)
	if err != nil {
		log.Fatalf("load config %q: %v", *configPath, err)
	}

	store, err := im.OpenStore(config.DatabasePath)
	if err != nil {
		log.Fatalf("open IM store: %v", err)
	}
	defer store.Close()

	app := reactor.New()
	im.NewService(store, config.EchoDelay, config.PresenceLease).Register(app)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := serve(ctx, config, app); err != nil && ctx.Err() == nil {
		log.Fatalf("server: %v", err)
	}
	log.Println("Lyune Reactor stopped")
}

func serve(ctx context.Context, config reactorconfig.Config, app *reactor.App) error {
	if n := config.NATS; n != nil {
		return natsbackend.Serve(ctx, natsbackend.Config{
			URL: n.URL, SubjectPrefix: n.SubjectPrefix, Routes: n.Routes, Queue: n.Queue,
			Ready: func() { log.Printf("NATS subscriptions ready prefix=%s routes=%d", n.SubjectPrefix, len(n.Routes)) },
		}, app.Handler())
	}
	cert, err := tls.LoadX509KeyPair(config.CertFile, config.KeyFile)
	if err != nil {
		return err
	}
	cfg := backend.Config{Addr: config.Listen, TLS: &tls.Config{Certificates: []tls.Certificate{cert}}}
	log.Printf("Lyune Reactor starting listen=%s alpn=%s db=%s", config.Listen, protocol.ALPN, config.DatabasePath)
	return app.Serve(ctx, cfg)
}
