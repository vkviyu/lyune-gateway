//go:build game || integration

// Package gatewaytest samples a single-worker gateway child on loopback.
package gatewaytest

import (
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

type Probe struct {
	Process *os.Process
	Log     string
	request int
}

// Snapshot requests one fresh pair of worker metrics and health lines. Read
// only the new log tail, which can arrive in multiple writes. Call serially.
func (p *Probe) Snapshot(t *testing.T) map[string]string {
	t.Helper()
	f, err := os.Open(p.Log)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	offset, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Process.Signal(syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	p.request++
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		tail, err := io.ReadAll(f)
		if err != nil {
			t.Fatal(err)
		}
		values := make(map[string]string)
		lines := strings.Split(string(tail), "\n")
		for _, line := range lines[:len(lines)-1] {
			if !strings.Contains(line, "[METRICS] ") && !strings.Contains(line, "[HEALTH] ") {
				continue
			}
			for _, field := range strings.Fields(line) {
				if key, val, ok := strings.Cut(field, "="); ok {
					values[key] = val
				}
			}
			if values["request"] == strconv.Itoa(p.request) && values["clients"] != "" {
				return values
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("gateway did not publish snapshot %d", p.request)
	return nil
}
