package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/client-agent/internal/agent"
	agentconfig "github.com/vkviyu/lyune-gateway/validation/client-agent/internal/config"
)

func main() {
	configPath := flag.String("config", "config/client-agent.json", "client-agent JSON configuration file")
	flag.Parse()

	cfg, err := agentconfig.Load(*configPath)
	if err != nil {
		log.Fatalf("load config %q: %v", *configPath, err)
	}

	srv := agent.New(cfg)
	httpServer := &http.Server{
		Addr:              cfg.Listen,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("Lyune validation client-agent listening on http://%s gateway=%s server_name=%s", cfg.Listen, cfg.GatewayAddress, cfg.ServerName)
	log.Fatal(httpServer.ListenAndServe())
}
