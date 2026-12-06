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
