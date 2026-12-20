package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reactor.json")
	err := os.WriteFile(path, []byte(`{
		"listen": "127.0.0.1:9443",
		"certificate_file": "server.crt",
		"private_key_file": "server.key",
		"database_path": "reactor.sqlite",
		"echo_delay": "250ms",
		"presence_lease": "45s"
	}`), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	config, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if config.Listen != "127.0.0.1:9443" || config.CertFile != "server.crt" ||
		config.KeyFile != "server.key" || config.DatabasePath != "reactor.sqlite" ||
		config.EchoDelay != 250*time.Millisecond || config.PresenceLease != 45*time.Second {
		t.Fatalf("unexpected config: %+v", config)
	}
}

func TestLoadRejectsUnknownFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reactor.json")
	err := os.WriteFile(path, []byte(`{
		"listen": "127.0.0.1:9443",
		"certificate_file": "server.crt",
		"private_key_file": "server.key",
		"database_path": "reactor.sqlite",
		"echo_delay": "0s",
		"presence_lease": "45s",
		"unexpected": true
	}`), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("expected unknown-field error, got %v", err)
	}
}

func TestLoadRejectsShortPresenceLease(t *testing.T) {
	path := filepath.Join(t.TempDir(), "reactor.json")
	err := os.WriteFile(path, []byte(`{
		"listen": "127.0.0.1:9443",
		"certificate_file": "server.crt",
		"private_key_file": "server.key",
		"database_path": "reactor.sqlite",
		"echo_delay": "0s",
		"presence_lease": "15s"
	}`), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := Load(path); err == nil {
		t.Fatal("expected short presence lease to be rejected")
	}
}

func TestNATSConfig(t *testing.T) {
	const valid = `{
		"nats": {
			"url": "nats://127.0.0.1:4222", "subject_prefix": "lyune.im",
			"routes": [{"realm": 7, "group": 1, "route_key": 2}]
		},
		"database_path": "reactor.sqlite", "echo_delay": "0s", "presence_lease": "45s"
	}`
	path := filepath.Join(t.TempDir(), "reactor.json")
	load := func(value string) (Config, error) {
		t.Helper()
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}
	cfg, err := load(valid)
	if err != nil || cfg.NATS == nil || len(cfg.NATS.Routes) != 1 || cfg.NATS.Routes[0].Realm != 7 || cfg.Listen != "" {
		t.Fatalf("unexpected NATS config: %+v, %v", cfg, err)
	}
	for _, invalid := range []string{
		strings.Replace(valid, `"nats":`, `"listen": "127.0.0.1:9443", "nats":`, 1),
		strings.Replace(valid, `"nats":`, `"certificate_file": "unused.pem", "nats":`, 1),
		strings.Replace(valid, `"lyune.im"`, `""`, 1),
		strings.Replace(valid, `[{"realm": 7, "group": 1, "route_key": 2}]`, `[]`, 1),
		strings.Replace(valid, `"subject_prefix"`, `"prefix"`, 1),
	} {
		if _, err := load(invalid); err == nil {
			t.Fatalf("unexpectedly accepted %s", invalid)
		}
	}
}
