// Package config loads the explicit Reactor startup configuration.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/vkviyu/lyune-gateway/validation/sdk/backend/nats"
)

const MinPresenceLease = 15 * time.Second

// NATS selects the broker adapter for the local IM example.
type NATS struct {
	URL           string              `json:"url"`
	SubjectPrefix string              `json:"subject_prefix"`
	Queue         string              `json:"queue"`
	Routes        []natsbackend.Route `json:"routes"`
}

// Config contains all values needed to start the Reactor process.
type Config struct {
	NATS          *NATS
	Listen        string
	CertFile      string
	KeyFile       string
	DatabasePath  string
	EchoDelay     time.Duration
	PresenceLease time.Duration
}

type fileConfig struct {
	NATS          *NATS  `json:"nats"`
	Listen        string `json:"listen"`
	CertFile      string `json:"certificate_file"`
	KeyFile       string `json:"private_key_file"`
	DatabasePath  string `json:"database_path"`
	EchoDelay     string `json:"echo_delay"`
	PresenceLease string `json:"presence_lease"`
}

// Load reads and validates a Reactor JSON configuration file.
//
// Relative paths are resolved against the process working directory.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}

	var raw fileConfig
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&raw); err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return Config{}, errors.New("parse config: multiple JSON values")
		}
		return Config{}, fmt.Errorf("parse config: %w", err)
	}

	config := Config{
		NATS:         raw.NATS,
		Listen:       raw.Listen,
		CertFile:     raw.CertFile,
		KeyFile:      raw.KeyFile,
		DatabasePath: raw.DatabasePath,
	}
	if n := config.NATS; n != nil {
		if config.Listen != "" || config.CertFile != "" || config.KeyFile != "" {
			return Config{}, errors.New("NATS and direct listener fields are mutually exclusive")
		}
		if n.URL == "" || n.SubjectPrefix == "" || len(n.Routes) == 0 || config.DatabasePath == "" {
			return Config{}, errors.New("NATS requires url, subject_prefix, routes and database_path")
		}
	} else if config.Listen == "" || config.CertFile == "" || config.KeyFile == "" || config.DatabasePath == "" {
		return Config{}, errors.New("listen, certificate_file, private_key_file, and database_path are required")
	}

	config.EchoDelay, err = time.ParseDuration(raw.EchoDelay)
	if err != nil || config.EchoDelay < 0 {
		return Config{}, fmt.Errorf("echo_delay must be a non-negative duration: %q", raw.EchoDelay)
	}
	config.PresenceLease, err = time.ParseDuration(raw.PresenceLease)
	if err != nil || config.PresenceLease <= MinPresenceLease {
		return Config{}, fmt.Errorf("presence_lease must be greater than %s: %q", MinPresenceLease, raw.PresenceLease)
	}
	return config, nil
}
